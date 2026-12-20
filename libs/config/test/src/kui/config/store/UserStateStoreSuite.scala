package kui.config.store

import java.time.Instant

import cats.effect.{IO, Ref}
import fs2.Stream
import io.circe.syntax.*
import io.circe.{Decoder, Json}
import org.scalacheck.{Gen, Prop}

import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, KuiError}
import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.{KuiIOSuite, KuiSuite}

final class UserStateStoreSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("prod-eu")
  private val alice =
    Principal(UserName.unsafe("alice@example.com"), Set(RoleName.unsafe("ops")), PrincipalKind.Session)
  private val appearance = UiAppearance(UiTheme.Dark, UiAccent.Teal, UiDensity.Compact)
  private val messageBrowser = MessageBrowserSettings(250, MessageViewMode.Infinite)
  private val readAt = Instant.parse("2026-09-21T12:00:00Z")

  test("principal keys are stable, cluster scoped and contain no identity") {
    val same = UserStateKey.of(cluster, alice)
    val otherCluster = UserStateKey.of(ClusterId.unsafe("prod-us"), alice)
    val otherKind = UserStateKey.of(cluster, alice.copy(kind = PrincipalKind.Bearer))

    assertEquals(same, UserStateKey.of(cluster, alice))
    assertNotEquals(same, otherCluster)
    assertNotEquals(same, otherKind)
    assert(!same.render.contains("alice"), same.render)
    assert(!same.render.contains("example"), same.render)
    assertEquals(StoreKey.parse(same.render), Right(same))
  }

  test("appearance, message browsing and alert watermark survive reconstruction") {
    for {
      config <- RefStore.create
      first = UserStateStore[IO](config)
      saved <- first.putAppearance(cluster, alice, appearance)
      _ = assertEquals(saved, Right(appearance))
      browsing <- first.putMessageBrowser(cluster, alice, messageBrowser)
      _ = assertEquals(browsing, Right(messageBrowser))
      marked <- first.markAlertsRead(cluster, alice, readAt)
      _ = assertEquals(marked, Right(readAt))
      second = UserStateStore[IO](config)
      restored <- second.get(cluster, alice)
      _ = assertEquals(restored, Right(UserState(Some(appearance), Some(messageBrowser), Some(readAt))))
    } yield ()
  }

  test("independent writes preserve the field they do not own") {
    for {
      config <- RefStore.create
      state = UserStateStore[IO](config)
      _ <- state.markAlertsRead(cluster, alice, readAt)
      _ <- state.putAppearance(cluster, alice, appearance)
      _ <- state.putMessageBrowser(cluster, alice, messageBrowser)
      afterAppearance <- state.get(cluster, alice)
      _ = assertEquals(
        afterAppearance,
        Right(UserState(Some(appearance), Some(messageBrowser), Some(readAt)))
      )
      later = readAt.plusSeconds(60)
      _ <- state.markAlertsRead(cluster, alice, later)
      afterRead <- state.get(cluster, alice)
      _ = assertEquals(afterRead, Right(UserState(Some(appearance), Some(messageBrowser), Some(later))))
    } yield ()
  }

  test("a conflict is retried against the winning record instead of losing its field") {
    for {
      underlying <- RefStore.create
      racing <- ConflictOnceStore.create(underlying, UserStateKey.of(cluster, alice), readAt)
      state = UserStateStore[IO](racing)
      saved <- state.putAppearance(cluster, alice, appearance)
      _ = assertEquals(saved, Right(appearance))
      restored <- state.get(cluster, alice)
      _ = assertEquals(restored, Right(UserState(Some(appearance), None, Some(readAt))))
    } yield ()
  }

  test("unknown appearance values make the stored state unreadable rather than silently defaulting") {
    for {
      config <- RefStore.create
      key = UserStateKey.of(cluster, alice)
      _ <- config.put(
        key,
        Json.obj(
          "formatVersion" -> Json.fromInt(1),
          "appearance" -> Json.obj(
            "theme" -> Json.fromString("solarized"),
            "accent" -> Json.fromString("teal"),
            "density" -> Json.fromString("compact")
          )
        ),
        None,
        "test"
      )
      restored <- UserStateStore[IO](config).get(cluster, alice)
      _ = assert(restored.isLeft, restored)
      _ = assertEquals(restored.left.toOption.map(_.code.wire), Some("KUI-STORE-ENVELOPE"))
    } yield ()
  }

  test("putMessageBrowser rejects out-of-range pageSize without corrupting existing user state") {
    for {
      config <- RefStore.create
      state = UserStateStore[IO](config)
      _ <- state.putAppearance(cluster, alice, appearance)
      _ <- state.markAlertsRead(cluster, alice, readAt)
      tooSmall <- state.putMessageBrowser(cluster, alice, MessageBrowserSettings(0, MessageViewMode.Pages))
      negative <- state.putMessageBrowser(
        cluster,
        alice,
        MessageBrowserSettings(-5, MessageViewMode.Infinite)
      )
      tooLarge <- state.putMessageBrowser(
        cluster,
        alice,
        MessageBrowserSettings(MessageBrowserSettings.MaxPageSize + 1, MessageViewMode.Pages)
      )
      _ = List(tooSmall, negative, tooLarge).foreach {
        case Left(ApplicationError.Invalid(msg, fields)) =>
          assert(msg.contains("pageSize"), msg)
          assertEquals(fields, List(FieldError.of("pageSize", msg)))
        case other => fail(s"expected ApplicationError.Invalid, got $other")
      }
      _ = List(tooSmall, negative, tooLarge).foreach { result =>
        assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Validation))
      }
      // Existing fields remain readable and updatable after rejected writes.
      restored <- state.get(cluster, alice)
      _ = assertEquals(restored, Right(UserState(Some(appearance), None, Some(readAt))))
      saved <- state.putMessageBrowser(cluster, alice, messageBrowser)
      _ = assertEquals(saved, Right(messageBrowser))
      updatedAppearance = appearance.copy(theme = UiTheme.Light)
      _ <- state.putAppearance(cluster, alice, updatedAppearance)
      later = readAt.plusSeconds(120)
      _ <- state.markAlertsRead(cluster, alice, later)
      finalState <- state.get(cluster, alice)
      _ = assertEquals(
        finalState,
        Right(UserState(Some(updatedAppearance), Some(messageBrowser), Some(later)))
      )
    } yield ()
  }

  test("MessageBrowserSettings.from validates pageSize boundaries") {
    assertEquals(
      MessageBrowserSettings.from(MessageBrowserSettings.MinPageSize, MessageViewMode.Pages),
      Right(MessageBrowserSettings(MessageBrowserSettings.MinPageSize, MessageViewMode.Pages))
    )
    assertEquals(
      MessageBrowserSettings.from(MessageBrowserSettings.MaxPageSize, MessageViewMode.Infinite),
      Right(MessageBrowserSettings(MessageBrowserSettings.MaxPageSize, MessageViewMode.Infinite))
    )
    assert(MessageBrowserSettings.from(0, MessageViewMode.Pages).isLeft)
    assert(MessageBrowserSettings.from(-1, MessageViewMode.Pages).isLeft)
    assert(MessageBrowserSettings.from(MessageBrowserSettings.MaxPageSize + 1, MessageViewMode.Pages).isLeft)
  }
}

final class UserStateCodecSuite extends KuiSuite {

  private val genTheme: Gen[UiTheme] = Gen.oneOf(UiTheme.values.toIndexedSeq)
  private val genAccent: Gen[UiAccent] = Gen.oneOf(UiAccent.values.toIndexedSeq)
  private val genDensity: Gen[UiDensity] = Gen.oneOf(UiDensity.values.toIndexedSeq)
  private val genMode: Gen[MessageViewMode] = Gen.oneOf(MessageViewMode.values.toIndexedSeq)

  private val genAppearance: Gen[UiAppearance] =
    for {
      theme <- genTheme
      accent <- genAccent
      density <- genDensity
    } yield UiAppearance(theme, accent, density)

  private val genMessageBrowser: Gen[MessageBrowserSettings] =
    for {
      pageSize <- Gen.chooseNum(MessageBrowserSettings.MinPageSize, MessageBrowserSettings.MaxPageSize)
      mode <- genMode
    } yield MessageBrowserSettings(pageSize, mode)

  private val genInstant: Gen[Instant] =
    Gen.chooseNum(0L, 4_102_444_800_000L).map(Instant.ofEpochMilli)

  private val genUserState: Gen[UserState] =
    for {
      appearance <- Gen.option(genAppearance)
      browser <- Gen.option(genMessageBrowser)
      readAt <- Gen.option(genInstant)
    } yield UserState(appearance, browser, readAt)

  property("MessageBrowserSettings codec round-trips every valid pageSize and mode") {
    Prop.forAll(genMessageBrowser) { settings =>
      Decoder[MessageBrowserSettings].decodeJson(settings.asJson) == Right(settings)
    }
  }

  property("MessageBrowserSettings codec rejects every out-of-range pageSize") {
    val genOutOfRange = Gen.oneOf(
      Gen.chooseNum(Int.MinValue, MessageBrowserSettings.MinPageSize - 1),
      Gen.chooseNum(MessageBrowserSettings.MaxPageSize + 1, Int.MaxValue)
    )
    Prop.forAll(genOutOfRange, genMode) { (pageSize, mode) =>
      val invalid = MessageBrowserSettings(pageSize, mode)
      MessageBrowserSettings.from(pageSize, mode).isLeft &&
      Decoder[MessageBrowserSettings].decodeJson(invalid.asJson).isLeft
    }
  }

  property("UserState codec round-trips arbitrary valid states") {
    Prop.forAll(genUserState) { state =>
      Decoder[UserState].decodeJson(state.asJson) == Right(state)
    }
  }
}

final private class RefStore private (records: Ref[IO, Map[StoreKey, StoreRecord]]) extends ConfigStore[IO] {
  def get(key: StoreKey): IO[Option[StoreRecord]] = records.get.map(_.get(key))
  def list(section: StoreSection): IO[List[StoreRecord]] =
    records.get.map(_.values.filter(_.key.section == section).toList.sortBy(_.key.render))
  def put(
      key: StoreKey,
      payload: Json,
      baseVersion: Option[Long],
      updatedBy: String
  ): IO[Either[KuiError, StoreRecord]] =
    records.modify { held =>
      val current = held.get(key)
      if current.map(_.version) != baseVersion then held -> Left(RefStore.conflict)
      else {
        val next = current.fold(StoreRecord.create(key, payload, updatedBy, RefStore.At))(
          StoreRecord.next(_, payload, updatedBy, RefStore.At)
        )
        held.updated(key, next) -> Right(next)
      }
    }
  def delete(key: StoreKey, baseVersion: Long, updatedBy: String): IO[Either[KuiError, Unit]] =
    records.update(_ - key).as(Right(()))
  def changes: Stream[IO, StoreChange] = Stream.never
  def health: IO[StoreHealth] = IO.pure(StoreHealth.Healthy(0L, RefStore.At, Nil))
}

private object RefStore {
  val At: Instant = Instant.parse("2026-09-21T10:00:00Z")
  val conflict: KuiError = kui.kernel.error.ApplicationError.Remote(
    kui.kernel.error.ErrorCode.ConfigVersionConflict,
    "conflict",
    Nil
  )
  def create: IO[RefStore] = Ref.of[IO, Map[StoreKey, StoreRecord]](Map.empty).map(new RefStore(_))
}

final private class ConflictOnceStore private (
    delegate: RefStore,
    target: StoreKey,
    marker: Instant,
    first: Ref[IO, Boolean]
) extends ConfigStore[IO] {
  def get(key: StoreKey): IO[Option[StoreRecord]] = delegate.get(key)
  def list(section: StoreSection): IO[List[StoreRecord]] = delegate.list(section)
  def put(
      key: StoreKey,
      payload: Json,
      baseVersion: Option[Long],
      updatedBy: String
  ): IO[Either[KuiError, StoreRecord]] =
    first.getAndSet(false).flatMap {
      case true if key == target =>
        val winner = UserState(None, None, Some(marker)).asJson
        delegate.put(key, winner, baseVersion, "racing-writer").as(Left(RefStore.conflict))
      case _ => delegate.put(key, payload, baseVersion, updatedBy)
    }
  def delete(key: StoreKey, baseVersion: Long, updatedBy: String): IO[Either[KuiError, Unit]] =
    delegate.delete(key, baseVersion, updatedBy)
  def changes: Stream[IO, StoreChange] = delegate.changes
  def health: IO[StoreHealth] = delegate.health
}

private object ConflictOnceStore {
  def create(delegate: RefStore, target: StoreKey, marker: Instant): IO[ConflictOnceStore] =
    Ref.of[IO, Boolean](true).map(new ConflictOnceStore(delegate, target, marker, _))
}
