package kui.topic.infrastructure

import cats.syntax.all.*
import cats.{Functor, Monad}

import kui.cluster.client.{ClusterProfile, ClusterProfiles as ClientProfiles}
import kui.kernel.ClusterId
import kui.kernel.cluster.ClusterConnection
import kui.topic.domain.{ClusterProfiles as DomainProfiles, ClusterRef}

/** Adapts `services/cluster/client`'s live [[ClientProfiles]] to the topic domain's [[DomainProfiles]] port
  * and provides live [[ClusterConnection]] resolution for Kafka adapters.
  *
  * Credentials and connection tuning stay confined to `infrastructure` while the domain and application
  * layers see only [[ClusterRef]].
  */
object ClusterProfileAdapter {

  def adapt[F[_]: Monad](profiles: ClientProfiles[F]): DomainProfiles[F] =
    new DomainProfiles[F] {
      def all: F[List[ClusterRef]] =
        profiles.all.map(_.values.toList.map(refOf).sorted)

      def get(id: ClusterId): F[Option[ClusterRef]] =
        profiles.get(id).map(_.map(refOf))

      def onChange(handler: Set[ClusterId] => F[Unit]): F[F[Unit]] =
        profiles.onChange(_ => profiles.all.flatMap(current => handler(current.keySet)))
    }

  def connectionLookup[F[_]: Functor](
      profiles: ClientProfiles[F]
  ): ClusterId => F[Option[ClusterConnection]] =
    id => profiles.get(id).map(_.map(_.connection))

  private def refOf(profile: ClusterProfile): ClusterRef =
    ClusterRef(profile.id, profile.name, profile.readOnly)
}
