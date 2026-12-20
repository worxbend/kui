package kui.cluster.infrastructure.store

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json

import kui.cluster.domain.{
  AppearanceAccent,
  AppearanceDensity,
  AppearanceTheme,
  MessageBrowserSettings,
  MessageViewMode,
  UiAppearance,
  UiSettingsPrincipal
}
import kui.config.store.{StoreRecord, UserStateKey}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, UserName}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite

/** Unit coverage for [[StoredUiSettingsAdapter]]: every theme/accent/density/mode enum variant, `None`
  * defaults, principal/cluster isolation, field preservation across independent writes, invalid principal
  * kind rejection, and store error propagation.
  */
final class StoredUiSettingsAdapterSuite extends KuiIOSuite {

  private val Prod: ClusterId = ClusterId.unsafe("prod")
  private val Staging: ClusterId = ClusterId.unsafe("staging")
  private val AliceSession: UiSettingsPrincipal =
    UiSettingsPrincipal(PrincipalKind.Session.wire, UserName.unsafe("alice"))
  private val AliceBearer: UiSettingsPrincipal =
    UiSettingsPrincipal(PrincipalKind.Bearer.wire, UserName.unsafe("alice"))
  private val Anonymous: UiSettingsPrincipal =
    UiSettingsPrincipal(PrincipalKind.Anonymous.wire, UserName.unsafe("anonymous"))
  private val SystemUser: UiSettingsPrincipal =
    UiSettingsPrincipal(PrincipalKind.System.wire, UserName.unsafe("kui-cluster"))

  test("returns None for appearance and message browser when no record exists") {
    for {
      store <- StubConfigStore()
      adapter = new StoredUiSettingsAdapter[IO](store)
      appearance <- adapter.get(Prod, AliceSession)
      browser <- adapter.getMessageBrowser(Prod, AliceSession)
    } yield {
      assertEquals(appearance, Right(None))
      assertEquals(browser, Right(None))
    }
  }

  test("round-trips every AppearanceTheme, AppearanceAccent, and AppearanceDensity variant") {
    val combinations = for {
      theme <- AppearanceTheme.values.toList
      accent <- AppearanceAccent.values.toList
      density <- AppearanceDensity.values.toList
    } yield UiAppearance(theme, accent, density)

    for {
      store <- StubConfigStore()
      adapter = new StoredUiSettingsAdapter[IO](store)
      _ <- combinations.traverse_ { expected =>
        for {
          saved <- adapter.put(Prod, AliceSession, expected)
          loaded <- adapter.get(Prod, AliceSession)
        } yield {
          assertEquals(saved, Right(expected))
          assertEquals(loaded, Right(Some(expected)))
        }
      }
    } yield ()
  }

  test("round-trips every MessageViewMode variant and preserves appearance alongside message browser") {
    val appearance = UiAppearance(AppearanceTheme.Dark, AppearanceAccent.Amber, AppearanceDensity.Compact)

    for {
      store <- StubConfigStore()
      adapter = new StoredUiSettingsAdapter[IO](store)
      _ <- adapter.put(Prod, AliceSession, appearance)
      _ <- MessageViewMode.values.toList.zipWithIndex.traverse_ { (mode, idx) =>
        val settings = MessageBrowserSettings(pageSize = 50 + idx * 100, mode = mode)
        for {
          saved <- adapter.putMessageBrowser(Prod, AliceSession, settings)
          loaded <- adapter.getMessageBrowser(Prod, AliceSession)
          stillAppearance <- adapter.get(Prod, AliceSession)
        } yield {
          assertEquals(saved, Right(settings))
          assertEquals(loaded, Right(Some(settings)))
          assertEquals(stillAppearance, Right(Some(appearance)))
        }
      }
    } yield ()
  }

  test("isolates settings across principal kinds, principals, and clusters") {
    val dark = UiAppearance(AppearanceTheme.Dark, AppearanceAccent.Teal, AppearanceDensity.Compact)
    val light = UiAppearance(AppearanceTheme.Light, AppearanceAccent.Green, AppearanceDensity.Comfortable)
    val pages = MessageBrowserSettings(25, MessageViewMode.Pages)
    val infinite = MessageBrowserSettings(250, MessageViewMode.Infinite)

    for {
      store <- StubConfigStore()
      adapter = new StoredUiSettingsAdapter[IO](store)
      _ <- adapter.put(Prod, AliceSession, dark)
      _ <- adapter.put(Prod, AliceBearer, light)
      _ <- adapter.putMessageBrowser(Prod, Anonymous, pages)
      _ <- adapter.putMessageBrowser(Staging, SystemUser, infinite)
      sessionProd <- adapter.get(Prod, AliceSession)
      bearerProd <- adapter.get(Prod, AliceBearer)
      sessionStaging <- adapter.get(Staging, AliceSession)
      anonProd <- adapter.getMessageBrowser(Prod, Anonymous)
      sysStaging <- adapter.getMessageBrowser(Staging, SystemUser)
      sysProd <- adapter.getMessageBrowser(Prod, SystemUser)
    } yield {
      assertEquals(sessionProd, Right(Some(dark)))
      assertEquals(bearerProd, Right(Some(light)))
      assertEquals(sessionStaging, Right(None))
      assertEquals(anonProd, Right(Some(pages)))
      assertEquals(sysStaging, Right(Some(infinite)))
      assertEquals(sysProd, Right(None))
    }
  }

  test("rejects unknown principal kinds without touching the underlying store or echoing raw kind") {
    val rawKind = "invalid-kind\r\ncanary-secret"
    val invalid = UiSettingsPrincipal(rawKind, UserName.unsafe("alice"))

    for {
      store <- StubConfigStore()
      adapter = new StoredUiSettingsAdapter[IO](store)
      getAppearance <- adapter.get(Prod, invalid)
      putAppearance <- adapter.put(Prod, invalid, UiAppearance.Default)
      getBrowser <- adapter.getMessageBrowser(Prod, invalid)
      putBrowser <- adapter.putMessageBrowser(Prod, invalid, MessageBrowserSettings.Default)
      writes <- store.writes.get
    } yield {
      List(getAppearance, putAppearance, getBrowser, putBrowser).foreach { result =>
        assertEquals(result.left.map(_.code), Left(ErrorCode.Validation))
        assertEquals(result.left.map(_.message), Left("unknown principal kind"))
        assert(result.left.toOption.forall(e => !e.message.contains("canary-secret")))
      }
      assertEquals(writes, Nil)
    }
  }

  test("propagates store write failures and malformed stored payloads") {
    val storeFailure = InfrastructureError.Unreachable("config-store", "broker offline")
    val badKey = UserStateKey.of(Prod, Principal(UserName.unsafe("alice"), Set.empty, PrincipalKind.Session))
    val malformedRecord =
      StoreRecord(1, badKey, 1L, StubConfigStore.At, "test", deleted = false, Json.obj("bad" -> Json.True))

    for {
      store <- StubConfigStore()
      adapter = new StoredUiSettingsAdapter[IO](store)
      _ <- store.failWritesWith(storeFailure)
      writeAppearance <- adapter.put(Prod, AliceSession, UiAppearance.Default)
      writeBrowser <- adapter.putMessageBrowser(Prod, AliceSession, MessageBrowserSettings.Default)
      _ <- store.hold(malformedRecord)
      readMalformedAppearance <- adapter.get(Prod, AliceSession)
      readMalformedBrowser <- adapter.getMessageBrowser(Prod, AliceSession)
    } yield {
      assertEquals(writeAppearance, Left(storeFailure))
      assertEquals(writeBrowser, Left(storeFailure))
      assertEquals(readMalformedAppearance.left.map(_.code), Left(ErrorCode.StoreEnvelope))
      assertEquals(readMalformedBrowser.left.map(_.code), Left(ErrorCode.StoreEnvelope))
    }
  }
}
