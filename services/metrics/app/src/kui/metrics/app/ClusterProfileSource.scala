package kui.metrics.app

import cats.effect.kernel.{Async, Resource}
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.client.{ClusterProfiles, RemoteClusterProfiles}
import kui.config.{ClusterConfig, KuiConfig, UrlPolicy}
import kui.kernel.UserName
import kui.observability.Telemetry
import kui.security.PrincipalCodec

/** Deployment-owned adapter of the shared profile client. No independent refresh timer. */
private[app] object ClusterProfileSource {
  private val Identity: UserName = UserName.unsafe("kui-metrics")

  def snapshot[F[_]: Async](profiles: ClusterProfiles[F]): F[List[ClusterConfig]] =
    RemoteClusterProfiles.snapshot(profiles)

  def changes[F[_]: Async](profiles: ClusterProfiles[F]): Stream[F, List[ClusterConfig]] =
    RemoteClusterProfiles.changes(profiles)

  def remote[F[_]: Async](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy
  ): Resource[F, ClusterProfiles[F]] =
    RemoteClusterProfiles.resource(config, "metrics", Identity, telemetry, principals, logger, policy)
}
