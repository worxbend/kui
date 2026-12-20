package kui.cluster.infrastructure.store

import cats.Monad
import cats.syntax.all.*

import kui.cluster.domain.{
  AppearanceAccent,
  AppearanceDensity,
  AppearanceTheme,
  MessageBrowserSettings as DomainMessageBrowser,
  MessageViewMode as DomainMessageViewMode,
  UiAppearance as DomainAppearance,
  UiPrincipalKind,
  UiSettingsPrincipal,
  UiSettingsRepository
}
import kui.config.store.{
  ConfigStore,
  MessageBrowserSettings as StoredMessageBrowser,
  MessageViewMode as StoredMessageViewMode,
  UiAccent,
  UiAppearance as StoredAppearance,
  UiDensity,
  UiTheme,
  UserStateStore
}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.security.{Principal, PrincipalKind}

/** Persistence adapter mapping the cluster domain's UI settings onto the shared principal record in
  * `__kui_config`.
  */
final class StoredUiSettingsAdapter[F[_]: Monad](metadata: ConfigStore[F]) extends UiSettingsRepository[F] {
  private val users = UserStateStore[F](metadata)

  def get(
      cluster: ClusterId,
      principal: UiSettingsPrincipal
  ): F[Either[KuiError, Option[DomainAppearance]]] =
    withPrincipal(principal)(p => users.get(cluster, p).map(_.map(_.appearance.map(toDomain))))

  def put(
      cluster: ClusterId,
      principal: UiSettingsPrincipal,
      appearance: DomainAppearance
  ): F[Either[KuiError, DomainAppearance]] =
    withPrincipal(principal)(p =>
      users
        .putAppearance(cluster, p, toStored(appearance))
        .map(_.map(toDomain))
    )

  def getMessageBrowser(
      cluster: ClusterId,
      principal: UiSettingsPrincipal
  ): F[Either[KuiError, Option[DomainMessageBrowser]]] =
    withPrincipal(principal)(p =>
      users.get(cluster, p).map(_.map(_.messageBrowser.map(toDomainMessageBrowser)))
    )

  def putMessageBrowser(
      cluster: ClusterId,
      principal: UiSettingsPrincipal,
      settings: DomainMessageBrowser
  ): F[Either[KuiError, DomainMessageBrowser]] =
    withPrincipal(principal)(p =>
      users
        .putMessageBrowser(cluster, p, toStoredMessageBrowser(settings))
        .map(_.map(toDomainMessageBrowser))
    )

  private def toPrincipalKind(kind: UiPrincipalKind): PrincipalKind = kind match {
    case UiPrincipalKind.Session => PrincipalKind.Session
    case UiPrincipalKind.Bearer => PrincipalKind.Bearer
    case UiPrincipalKind.System => PrincipalKind.System
    case UiPrincipalKind.Anonymous => PrincipalKind.Anonymous
  }

  private def withPrincipal[A](principal: UiSettingsPrincipal)(
      f: Principal => F[Either[KuiError, A]]
  ): F[Either[KuiError, A]] =
    principal.principalKind match {
      case Some(kind) => f(Principal(principal.name, Set.empty, toPrincipalKind(kind)))
      case None =>
        (ApplicationError.Invalid(
          "unknown principal kind",
          List(FieldError.of("principal.kind", "must be a known principal kind"))
        ): KuiError).asLeft[A].pure[F]
    }

  private def toDomain(appearance: StoredAppearance): DomainAppearance =
    DomainAppearance(
      theme = appearance.theme match {
        case UiTheme.Auto => AppearanceTheme.Auto
        case UiTheme.Light => AppearanceTheme.Light
        case UiTheme.Dark => AppearanceTheme.Dark
      },
      accent = appearance.accent match {
        case UiAccent.Blue => AppearanceAccent.Blue
        case UiAccent.Teal => AppearanceAccent.Teal
        case UiAccent.Green => AppearanceAccent.Green
        case UiAccent.Amber => AppearanceAccent.Amber
      },
      density = appearance.density match {
        case UiDensity.Comfortable => AppearanceDensity.Comfortable
        case UiDensity.Compact => AppearanceDensity.Compact
      }
    )

  private def toStored(appearance: DomainAppearance): StoredAppearance =
    StoredAppearance(
      theme = appearance.theme match {
        case AppearanceTheme.Auto => UiTheme.Auto
        case AppearanceTheme.Light => UiTheme.Light
        case AppearanceTheme.Dark => UiTheme.Dark
      },
      accent = appearance.accent match {
        case AppearanceAccent.Blue => UiAccent.Blue
        case AppearanceAccent.Teal => UiAccent.Teal
        case AppearanceAccent.Green => UiAccent.Green
        case AppearanceAccent.Amber => UiAccent.Amber
      },
      density = appearance.density match {
        case AppearanceDensity.Comfortable => UiDensity.Comfortable
        case AppearanceDensity.Compact => UiDensity.Compact
      }
    )

  private def toDomainMessageBrowser(settings: StoredMessageBrowser): DomainMessageBrowser =
    DomainMessageBrowser(
      settings.pageSize,
      settings.mode match {
        case StoredMessageViewMode.Pages => DomainMessageViewMode.Pages
        case StoredMessageViewMode.Infinite => DomainMessageViewMode.Infinite
      }
    )

  private def toStoredMessageBrowser(settings: DomainMessageBrowser): StoredMessageBrowser =
    StoredMessageBrowser(
      settings.pageSize,
      settings.mode match {
        case DomainMessageViewMode.Pages => StoredMessageViewMode.Pages
        case DomainMessageViewMode.Infinite => StoredMessageViewMode.Infinite
      }
    )
}
