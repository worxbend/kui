package kui.cluster.client

import cats.effect.kernel.{Async, Resource}
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import sttp.model.Uri

import kui.config.{ClusterConfig, HttpTlsConfig, KuiConfig, UrlPolicy}
import kui.http.upstream.HttpTls
import kui.kernel.{ServiceId, UserName}
import kui.observability.Telemetry
import kui.security.PrincipalCodec

/** Shared remote cluster-profile wiring, `ClusterProfile -> ClusterConfig` projection, and collector
  * constructors for services backed by [[ClusterProfiles]].
  */
object RemoteClusterProfiles {

  private val ClusterServiceId: ServiceId = ServiceId.unsafe("cluster")

  /** Projects a resolved [[ClusterProfile]] into the static [[ClusterConfig]] shape consumed by collectors.
    */
  def toClusterConfig(profile: ClusterProfile): ClusterConfig = {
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

  /** Reads the current resolved cluster profiles as sorted [[ClusterConfig]] values. */
  def snapshot[F[_]: Async](profiles: ClusterProfiles[F]): F[List[ClusterConfig]] =
    ClusterProfileSnapshots.snapshot(profiles)(toClusterConfig)

  /** Streams coalesced [[ClusterConfig]] snapshots as cluster profiles change. */
  def changes[F[_]: Async](profiles: ClusterProfiles[F]): Stream[F, List[ClusterConfig]] =
    ClusterProfileSnapshots.changes(profiles)(toClusterConfig)

  /** Builds a standalone [[HttpClusterProfiles]] resource using `kui.clusterProfiles.url` or
    * `kui.gateway.services.cluster.url` for the given standalone `serviceName` and client `identity`.
    */
  def resource[F[_]: Async](
      config: KuiConfig,
      serviceName: String,
      identity: UserName,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy
  ): Resource[F, ClusterProfiles[F]] = {
    val configured = config.clusterProfiles
    val url =
      configured.map(_.url).orElse(config.gateway.services.get(ClusterServiceId).map(_.url))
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
              s"the standalone $serviceName service requires kui.clusterProfiles.url (or kui.gateway.services.cluster.url) for live cluster profiles"
            )
          )
        )
      )
      backend <- HttpTls.resource[F](HttpTlsConfig.Default, policy)
      profiles <- HttpClusterProfiles.resource[F](
        Uri.unsafeParse(target.value),
        backend,
        principals,
        identity,
        settings,
        telemetry,
        logger
      )
    } yield profiles
  }

  /** Allocates a [[ClusterCollectors]] owner keyed by `ClusterConfig.id` with full-config rebuild equality.
    */
  def collectors[F[_]: Async, A](initial: List[ClusterConfig])(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, ClusterCollectors[F, ClusterConfig, ClusterConfig, A]] =
    ClusterCollectors.resource[F, ClusterConfig, A](initial, _.id)(build)

  /** Allocates a [[ClusterCollectors]] owner keyed by `ClusterConfig.id` with an explicit `rebuildKey`. */
  def collectors[F[_]: Async, K, A](initial: List[ClusterConfig], rebuildKey: ClusterConfig => K)(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, ClusterCollectors[F, ClusterConfig, K, A]] =
    ClusterCollectors.resource[F, ClusterConfig, K, A](initial, _.id, rebuildKey)(build)
}
