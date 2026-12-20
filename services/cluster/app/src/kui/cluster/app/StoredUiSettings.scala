package kui.cluster.app

import cats.Monad

import kui.cluster.application.{MessageBrowserSettings, UiAppearance, UiSettingsStore}
import kui.cluster.infrastructure.store.StoredUiSettingsAdapter
import kui.config.store.ConfigStore
import kui.kernel.ClusterId
import kui.kernel.error.KuiError
import kui.security.Principal

/** Thin delegator retained in `kui.cluster.app` for source compatibility; the persistence adapter lives in
  * [[StoredUiSettingsAdapter]].
  */
final class StoredUiSettings[F[_]: Monad](metadata: ConfigStore[F]) extends UiSettingsStore[F] {
  private val delegate: UiSettingsStore[F] =
    UiSettingsStore.fromRepository(new StoredUiSettingsAdapter[F](metadata))

  def get(
      cluster: ClusterId,
      principal: Principal
  ): F[Either[KuiError, Option[UiAppearance]]] =
    delegate.get(cluster, principal)

  def put(
      cluster: ClusterId,
      principal: Principal,
      appearance: UiAppearance
  ): F[Either[KuiError, UiAppearance]] =
    delegate.put(cluster, principal, appearance)

  def getMessageBrowser(
      cluster: ClusterId,
      principal: Principal
  ): F[Either[KuiError, Option[MessageBrowserSettings]]] =
    delegate.getMessageBrowser(cluster, principal)

  def putMessageBrowser(
      cluster: ClusterId,
      principal: Principal,
      settings: MessageBrowserSettings
  ): F[Either[KuiError, MessageBrowserSettings]] =
    delegate.putMessageBrowser(cluster, principal, settings)
}
