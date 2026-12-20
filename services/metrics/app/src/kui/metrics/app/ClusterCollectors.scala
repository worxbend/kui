package kui.metrics.app

import cats.effect.kernel.{Async, Resource}

import kui.cluster.client.ClusterCollectors as SharedClusterCollectors
import kui.config.ClusterConfig

/** Thin `metrics/app` facade over the shared [[kui.cluster.client.ClusterCollectors]]. */
private[app] object ClusterCollectors {
  def resource[F[_]: Async, A](initial: List[ClusterConfig])(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, SharedClusterCollectors[F, ClusterConfig, ClusterConfig, A]] =
    SharedClusterCollectors.resource[F, ClusterConfig, A](initial, _.id)(build)

  def resource[F[_]: Async, K, A](initial: List[ClusterConfig], rebuildKey: ClusterConfig => K)(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, SharedClusterCollectors[F, ClusterConfig, K, A]] =
    SharedClusterCollectors.resource[F, ClusterConfig, K, A](initial, _.id, rebuildKey)(build)
}
