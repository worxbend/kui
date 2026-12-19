package kui.kafka

import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig

import kui.kernel.cluster.{ClientProperties, ClusterConnection, PropertyValue}

/** Purpose-specific timeout defaults and override precedence shared by all three Kafka client factories.
  *
  * `ConnectionProperties` renders security, identity, and `connection.overrides` once without mutating
  * purpose-specific timeouts. Each factory then applies its cluster timeout defaults from `connection.admin`
  * and re-applies `connection.overrides` last so explicit operator overrides always win.
  */
private[kafka] object ClientTimeouts {

  /** Kafka 4.x defaults `linger.ms` to 5ms and requires `delivery.timeout.ms >= linger.ms +
    * request.timeout.ms`.
    */
  private val DefaultLingerMs: Long = 5L

  def forAdmin(rendered: ClientProperties, connection: ClusterConnection): ClientProperties =
    applyDefaults(
      rendered,
      connection,
      Map(
        AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG ->
          PropertyValue.Plain(connection.admin.requestTimeout.toMillis.toString),
        AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG ->
          PropertyValue.Plain(connection.admin.apiTimeout.toMillis.toString)
      )
    )

  def forConsumer(rendered: ClientProperties, connection: ClusterConnection): ClientProperties =
    applyDefaults(
      rendered,
      connection,
      Map(
        ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG ->
          PropertyValue.Plain(connection.admin.requestTimeout.toMillis.toString),
        ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG ->
          PropertyValue.Plain(connection.admin.apiTimeout.toMillis.toString)
      )
    )

  /** Applies producer timeout defaults while preserving Kafka's `delivery.timeout.ms >= linger.ms +
    * request.timeout.ms` invariant when an operator overrides `request.timeout.ms` or `linger.ms` without
    * explicitly overriding `delivery.timeout.ms`.
    */
  def forProducer(rendered: ClientProperties, connection: ClusterConnection): ClientProperties = {
    val requestTimeoutMs = connection.admin.requestTimeout.toMillis
    val apiTimeoutMs = connection.admin.apiTimeout.toMillis
    val effectiveRequestTimeoutMs =
      nonNegativeLongOverride(connection.overrides, ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG)
        .getOrElse(requestTimeoutMs)
    val effectiveLingerMs =
      nonNegativeLongOverride(connection.overrides, ProducerConfig.LINGER_MS_CONFIG)
        .getOrElse(DefaultLingerMs)
    val deliveryTimeoutMs =
      math.max(apiTimeoutMs, saturatingAdd(effectiveRequestTimeoutMs, effectiveLingerMs))

    applyDefaults(
      rendered,
      connection,
      Map(
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> PropertyValue.Plain(requestTimeoutMs.toString),
        ProducerConfig.MAX_BLOCK_MS_CONFIG -> PropertyValue.Plain(apiTimeoutMs.toString),
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG -> PropertyValue.Plain(deliveryTimeoutMs.toString)
      )
    )
  }

  private def applyDefaults(
      rendered: ClientProperties,
      connection: ClusterConnection,
      defaults: Map[String, PropertyValue]
  ): ClientProperties =
    rendered ++ ClientProperties.fromMap(defaults) ++ connection.overrides

  private def nonNegativeLongOverride(overrides: ClientProperties, key: String): Option[Long] =
    overrides
      .get(key)
      .flatMap(value => value.unsafeValue.trim.toLongOption)
      .filter(_ >= 0L)

  private def saturatingAdd(left: Long, right: Long): Long =
    if left > Long.MaxValue - right then Long.MaxValue else left + right
}
