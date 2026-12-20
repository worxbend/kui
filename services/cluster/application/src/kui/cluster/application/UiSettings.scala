package kui.cluster.application

import cats.Monad
import cats.syntax.all.*

import kui.cluster.domain.{UiPrincipalKind, UiSettingsPrincipal, UiSettingsRepository}
import kui.kernel.ClusterId
import kui.kernel.error.KuiError
import kui.security.{Principal, PrincipalKind}

type AppearanceTheme = kui.cluster.domain.AppearanceTheme
val AppearanceTheme: kui.cluster.domain.AppearanceTheme.type = kui.cluster.domain.AppearanceTheme

type AppearanceAccent = kui.cluster.domain.AppearanceAccent
val AppearanceAccent: kui.cluster.domain.AppearanceAccent.type = kui.cluster.domain.AppearanceAccent

type AppearanceDensity = kui.cluster.domain.AppearanceDensity
val AppearanceDensity: kui.cluster.domain.AppearanceDensity.type = kui.cluster.domain.AppearanceDensity

type UiAppearance = kui.cluster.domain.UiAppearance
val UiAppearance: kui.cluster.domain.UiAppearance.type = kui.cluster.domain.UiAppearance

type MessageViewMode = kui.cluster.domain.MessageViewMode
val MessageViewMode: kui.cluster.domain.MessageViewMode.type = kui.cluster.domain.MessageViewMode

type MessageBrowserSettings = kui.cluster.domain.MessageBrowserSettings
val MessageBrowserSettings: kui.cluster.domain.MessageBrowserSettings.type =
  kui.cluster.domain.MessageBrowserSettings

/** Persistence boundary for principal-scoped settings. */
trait UiSettingsStore[F[_]] {
  def get(cluster: ClusterId, principal: Principal): F[Either[KuiError, Option[UiAppearance]]]
  def put(
      cluster: ClusterId,
      principal: Principal,
      appearance: UiAppearance
  ): F[Either[KuiError, UiAppearance]]
  def getMessageBrowser(
      cluster: ClusterId,
      principal: Principal
  ): F[Either[KuiError, Option[MessageBrowserSettings]]]
  def putMessageBrowser(
      cluster: ClusterId,
      principal: Principal,
      settings: MessageBrowserSettings
  ): F[Either[KuiError, MessageBrowserSettings]]
}

object UiSettingsStore {

  /** Adapts the domain's pure [[UiSettingsRepository]] port to the application's `Principal` boundary. */
  def fromRepository[F[_]](repository: UiSettingsRepository[F]): UiSettingsStore[F] =
    new UiSettingsStore[F] {
      private def kindOf(kind: PrincipalKind): UiPrincipalKind = kind match {
        case PrincipalKind.Session => UiPrincipalKind.Session
        case PrincipalKind.Bearer => UiPrincipalKind.Bearer
        case PrincipalKind.System => UiPrincipalKind.System
        case PrincipalKind.Anonymous => UiPrincipalKind.Anonymous
      }

      private def keyOf(principal: Principal): UiSettingsPrincipal =
        UiSettingsPrincipal.of(kindOf(principal.kind), principal.name)

      def get(cluster: ClusterId, principal: Principal): F[Either[KuiError, Option[UiAppearance]]] =
        repository.get(cluster, keyOf(principal))

      def put(
          cluster: ClusterId,
          principal: Principal,
          appearance: UiAppearance
      ): F[Either[KuiError, UiAppearance]] =
        repository.put(cluster, keyOf(principal), appearance)

      def getMessageBrowser(
          cluster: ClusterId,
          principal: Principal
      ): F[Either[KuiError, Option[MessageBrowserSettings]]] =
        repository.getMessageBrowser(cluster, keyOf(principal))

      def putMessageBrowser(
          cluster: ClusterId,
          principal: Principal,
          settings: MessageBrowserSettings
      ): F[Either[KuiError, MessageBrowserSettings]] =
        repository.putMessageBrowser(cluster, keyOf(principal), settings)
    }
}

/** Resolves the cluster before touching metadata, keeping unknown cluster ids a truthful 404. */
final class UiSettingsUseCase[F[_]: Monad](
    registry: ClusterRegistry[F],
    store: UiSettingsStore[F]
) {
  def get(principal: Principal, cluster: ClusterId): F[Either[KuiError, UiAppearance]] =
    registry.resolve(cluster).flatMap {
      case Left(error) => error.asLeft[UiAppearance].pure[F]
      case Right(_) => store.get(cluster, principal).map(_.map(_.getOrElse(UiAppearance.Default)))
    }

  def put(
      principal: Principal,
      cluster: ClusterId,
      appearance: UiAppearance
  ): F[Either[KuiError, UiAppearance]] =
    registry.resolve(cluster).flatMap {
      case Left(error) => error.asLeft[UiAppearance].pure[F]
      case Right(_) => store.put(cluster, principal, appearance)
    }

  def getMessageBrowser(
      principal: Principal,
      cluster: ClusterId
  ): F[Either[KuiError, MessageBrowserSettings]] =
    registry.resolve(cluster).flatMap {
      case Left(error) => error.asLeft[MessageBrowserSettings].pure[F]
      case Right(_) =>
        store.getMessageBrowser(cluster, principal).map(_.map(_.getOrElse(MessageBrowserSettings.Default)))
    }

  def putMessageBrowser(
      principal: Principal,
      cluster: ClusterId,
      settings: MessageBrowserSettings
  ): F[Either[KuiError, MessageBrowserSettings]] =
    registry.resolve(cluster).flatMap {
      case Left(error) => error.asLeft[MessageBrowserSettings].pure[F]
      case Right(_) =>
        MessageBrowserSettings.from(settings.pageSize, settings.mode) match {
          case Left(error) => (error: KuiError).asLeft[MessageBrowserSettings].pure[F]
          case Right(valid) => store.putMessageBrowser(cluster, principal, valid)
        }
    }
}
