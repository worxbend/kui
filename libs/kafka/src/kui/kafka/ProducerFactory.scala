package kui.kafka

import cats.effect.{Async, Resource}
import fs2.io.file.Files
import fs2.kafka.{ProducerSettings, Serializer}
import org.apache.kafka.clients.producer.ProducerConfig
import org.typelevel.log4cats.Logger

import kui.kafka.auth.{ClientPurpose, ConnectionProperties}
import kui.kernel.cluster.{ClientProperties, ClusterConnection, PropertyValue}
import kui.kernel.error.KuiError

/** Turns a typed connection into fs2-kafka producer settings.
  *
  * KUI produces in exactly two places: the metadata store's writes (ADR-042) and, from M3, a message an
  * operator sends by hand. Both want the same two guarantees, and neither wants to argue about them at a call
  * site.
  */
object ProducerFactory {

  /** Kafka 4.x defaults `linger.ms` to 5ms and requires `delivery.timeout.ms >= linger.ms +
    * request.timeout.ms`.
    */
  private val DefaultLingerMs: Long = 5L

  /** `acks=all` and `enable.idempotence=true`.
    *
    * `acks=all` means a write is acknowledged only once every in-sync replica has it, which is the difference
    * between "the store said it saved my cluster" and "the store said it saved my cluster and then the leader
    * died". `enable.idempotence=true` means a retry inside the producer cannot write the record twice — and a
    * duplicated record on a compacted configuration topic is an optimistic-version conflict that never really
    * happened.
    *
    * Both are Kafka's own defaults in recent releases. They are set explicitly anyway, because a default is a
    * thing that changes and these two are load-bearing.
    */
  def settings[F[_]: {Async, Files}](
      connection: ClusterConnection,
      log: Option[Logger[F]] = None
  ): Resource[F, Either[KuiError, ProducerSettings[F, Array[Byte], Array[Byte]]]] =
    Resource
      .eval(ClientId.next[F](ClientPurpose.Producer, connection.id))
      .flatMap { clientId =>
        ConnectionProperties
          .resource[F](connection, ClientPurpose.Producer, clientId.value, log)
          .map(
            _.map { properties =>
              val effective = withProducerSettings(properties, connection)

              ProducerSettings[F, Array[Byte], Array[Byte]](
                Serializer.identity[F],
                Serializer.identity[F]
              )
                .withProperties(effective.unsafeValues)
                .withAcks(fs2.kafka.Acks.All)
                .withEnableIdempotence(true)
            }
          )
      }

  /** Applies cluster timeout defaults from `connection.admin` before re-applying `connection.overrides`,
    * matching `AdminClientPool.withAdminSettings` so explicit operator overrides always win.
    */
  private def withProducerSettings(
      rendered: ClientProperties,
      connection: ClusterConnection
  ): ClientProperties = {
    val requestTimeoutMs = connection.admin.requestTimeout.toMillis
    val apiTimeoutMs = connection.admin.apiTimeout.toMillis
    val deliveryTimeoutMs = math.max(apiTimeoutMs, requestTimeoutMs + DefaultLingerMs)

    val tuned = ClientProperties.fromMap(
      Map(
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> PropertyValue.Plain(requestTimeoutMs.toString),
        ProducerConfig.MAX_BLOCK_MS_CONFIG -> PropertyValue.Plain(apiTimeoutMs.toString),
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG -> PropertyValue.Plain(deliveryTimeoutMs.toString)
      )
    )

    rendered ++ tuned ++ connection.overrides
  }
}
