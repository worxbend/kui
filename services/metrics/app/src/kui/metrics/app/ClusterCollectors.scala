package kui.metrics.app

import cats.effect.kernel.{Async, Resource}

import kui.cluster.client.{ClusterCollectors as SharedClusterCollectors, RemoteClusterProfiles}
import kui.config.ClusterConfig

/** Thin `metrics/app` facade over [[kui.cluster.client.RemoteClusterProfiles.collectors]]. */
private[app] object ClusterCollectors {
  def resource[F[_]: Async, A](initial: List[ClusterConfig])(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, SharedClusterCollectors[F, ClusterConfig, ClusterConfig, A]] =
    RemoteClusterProfiles.collectors(initial)(build)

  def resource[F[_]: Async, K, A](initial: List[ClusterConfig], rebuildKey: ClusterConfig => K)(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, SharedClusterCollectors[F, ClusterConfig, K, A]] =
    RemoteClusterProfiles.collectors(initial, rebuildKey)(build)
}
