package kui.gateway.application

import kui.kernel.ServiceId

/** Canonical catalog of downstream KUI service identifiers known to the gateway.
  *
  * Living in `services/gateway/application` makes every downstream id visible to `application`, `api`, and
  * `app` with zero new module edges (honoring ADR-041 / `checkArchitecture`), eliminating duplicated
  * `ServiceId.unsafe(...)` literals across routing, search, stream relays, and wiring.
  */
object GatewayServices {

  val Cluster: ServiceId = ServiceId.unsafe("cluster")
  val Topic: ServiceId = ServiceId.unsafe("topic")
  val Consumer: ServiceId = ServiceId.unsafe("consumer")
  val Message: ServiceId = ServiceId.unsafe("message")
  val Schema: ServiceId = ServiceId.unsafe("schema")
  val Metrics: ServiceId = ServiceId.unsafe("metrics")
  val Alerts: ServiceId = ServiceId.unsafe("alerts")
  val Connect: ServiceId = ServiceId.unsafe("connect")
  val Ksql: ServiceId = ServiceId.unsafe("ksql")
  val Identity: ServiceId = ServiceId.unsafe("identity")

  /** Every downstream service id the gateway can route or aggregate. */
  val All: List[ServiceId] =
    List(Cluster, Topic, Consumer, Message, Schema, Metrics, Alerts, Connect, Ksql, Identity)
}
