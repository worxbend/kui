package kui.metrics.app

import cats.effect.kernel.{Async, Resource}
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import sttp.model.Uri

import kui.cluster.client.{
  ClusterProfile,
  ClusterProfileSnapshots,
  ClusterProfiles,
  ClusterProfilesConfig,
  HttpClusterProfiles
}
import kui.config.{ClusterConfig, HttpTlsConfig, KuiConfig, UrlPolicy}
import kui.http.upstream.HttpTls
import kui.kernel.{ServiceId, UserName}
import kui.observability.Telemetry
import kui.security.PrincipalCodec

/** Deployment-owned adapter of the shared profile client. No independent refresh timer. */
private[app] object ClusterProfileSource {
  private def toClusterConfig(profile: ClusterProfile): ClusterConfig = {
    val connection = profile.connection
    ClusterConfig(
      profile.id,
      profile.name,
      connection.bootstrapServers,
      connection.security,
      connection.overrides,
      profile.readOnly,
      connection.admin
    )
  }

  def snapshot[F[_]: Async](profiles: ClusterProfiles[F]): F[List[ClusterConfig]] =
    ClusterProfileSnapshots.snapshot(profiles)(toClusterConfig)

  def changes[F[_]: Async](profiles: ClusterProfiles[F]): Stream[F, List[ClusterConfig]] =
    ClusterProfileSnapshots.changes(profiles)(toClusterConfig)

  def remote[F[_]: Async](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy
  ): Resource[F, ClusterProfiles[F]] = {
    val configured = config.clusterProfiles
    val url =
      configured.map(_.url).orElse(config.gateway.services.get(ServiceId.unsafe("cluster")).map(_.url))
    val settings = configured.fold(ClusterProfilesConfig.default)(value =>
      ClusterProfilesConfig(
        value.pollInterval,
        value.requestTimeout,
        value.reconnectBackoff,
        value.maxReconnectBackoff
      )
    )
    for {
      target <- Resource.eval(
        Async[F].fromEither(
          url.toRight(
            new IllegalArgumentException(
              "the standalone metrics service requires kui.clusterProfiles.url (or kui.gateway.services.cluster.url) for live cluster profiles"
            )
          )
        )
      )
      backend <- HttpTls.resource[F](HttpTlsConfig.Default, policy)
      profiles <- HttpClusterProfiles.resource[F](
        Uri.unsafeParse(target.value),
        backend,
        principals,
        UserName.unsafe("kui-metrics"),
        settings,
        telemetry,
        logger
      )
    } yield profiles
  }
}
