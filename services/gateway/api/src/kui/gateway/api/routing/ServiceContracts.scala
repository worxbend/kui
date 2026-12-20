package kui.gateway.api.routing

import sttp.tapir.AnyEndpoint

import kui.alerts.contract.AlertsEndpoints
import kui.cluster.contract.{ClusterEndpoints, ClusterWriteEndpoints}
import kui.connect.contract.ConnectEndpoints
import kui.consumer.contract.{ConsumerEndpoints, ConsumerMutationEndpoints}
import kui.gateway.application.GatewayServices
import kui.kernel.ServiceId
import kui.ksql.contract.KsqlEndpoints
import kui.message.contract.{FilterEndpoints, MessageMutationEndpoints, TrackEndpoints}
import kui.metrics.contract.MetricsEndpoints
import kui.schema.contract.{SchemaEndpoints, SchemaMutationEndpoints}
import kui.topic.contract.{TopicAdminEndpoints, TopicEndpoints}

/** Which published contract belongs to which service id.
  *
  * The one place in the gateway that names another service. Every path, input, output and codec still comes
  * from that service's own `contract` module (ADR-041 rule A4 makes it the only edge allowed); what is
  * written here is only the association between the id an operator configures and the endpoint list to derive
  * routes from.
  *
  * It grows by one line per service across M1 to M9. A service the gateway has no contract for is not an
  * error: it is configured, polled, and reported in the capability snapshot, it simply has no proxied routes
  * yet. That is what lets a service be deployed before the gateway build that routes it.
  */
object ServiceContracts {

  val byService: Map[ServiceId, List[AnyEndpoint]] =
    Map(
      // Both lists. `ClusterWriteEndpoints` used to be deliberately absent, so that the one write M1
      // shipped had no public route while it had no screen. It has a screen now — the cluster
      // administration page — and an endpoint the browser cannot reach would make that screen a set of
      // buttons that answer 404. What keeps an unauthorised caller out is `ApplicationConfig.Edit`, which
      // is a rule the product can state, rather than the absence of a route, which is only a rule nobody
      // has got round to breaking.
      GatewayServices.Cluster -> (ClusterEndpoints.all ++ ClusterWriteEndpoints.all),
      // Both lists, because the topic service publishes its reads and its administration from two
      // objects: `TopicEndpoints` states that nothing in it changes a cluster, and `TopicAdminEndpoints`
      // carries create, configure, grow and delete with the marker, the plan phases and the CSRF header
      // ADR-045 and ADR-047 require. Leaving the second list out would be a set of endpoints no browser
      // could reach, which is a failure this project has already shipped once as a sidebar of dead links.
      GatewayServices.Topic -> (TopicEndpoints.all ++ TopicAdminEndpoints.all),
      // Both lists, because the consumer service publishes its reads and its mutations from two
      // objects: the reads are ordinary contract endpoints and the four mutation endpoints carry the
      // marker and the CSRF header ADR-047 requires. The gateway proxies them all the same way — it
      // rewrites the prefix and forwards the inputs, and the marker is read by policy, not by routing.
      GatewayServices.Consumer -> (ConsumerEndpoints.all ++ ConsumerMutationEndpoints.all),
      // Only the mutations. The message service's other endpoint is the browse *stream*, which is not a
      // request/response call and cannot be proxied by this derivation at all — `MessageStreamRoutes`
      // carries it, over `StreamProxy`, because a stream needs its own cancellation and heartbeat
      // handling rather than a request forwarded and a response awaited.
      // The mutations and the two filter endpoints. `FilterEndpoints` changes nothing on a cluster — one
      // compiles an expression, the other runs it against a record the caller sent — but both are still
      // ordinary request/response calls the browser has to be able to reach, and a filter editor with no
      // route to register against is a filter engine nothing can use, which is what MS-007 was.
      GatewayServices.Message -> (MessageMutationEndpoints.all ++ FilterEndpoints.all ++ TrackEndpoints.all),
      // Both lists, for the same reason as the topic and consumer services: the schema service
      // publishes its five reads from one object and its four bodied endpoints from another. The
      // second list holds the three writes — the two compatibility settings and the registration —
      // *and* the compatibility check, which is not a mutation at all: it is grouped by request shape,
      // not by effect, so leaving that list out would silently drop the one endpoint a registration
      // flow needs most. The two counts are asserted in `ServiceContractsSuite` rather than left as
      // prose, because this sentence has been wrong once already.
      GatewayServices.Schema -> (SchemaEndpoints.all ++ SchemaMutationEndpoints.all),
      // One list, because the metrics service publishes reads and no mutation: nothing it publishes
      // changes a cluster, and there is nothing for a read-only deployment to refuse. It is the eighth
      // service and the shortest entry in this map, which is the point of it — a service is added here
      // in one line, and its endpoints arrive without one. M7 adds four reads to that list and this
      // entry does not move.
      GatewayServices.Metrics -> MetricsEndpoints.all,
      // One list, and the ninth service. `AlertsEndpoints.all` is the feed read and the acknowledgement
      // write; the stream is deliberately not here, because `ContractRouting.derive` decodes and
      // re-encodes an upstream's JSON and that is the wrong thing to do to an event stream. A stream is
      // relayed by hand, the way `MessageStreamRoutes` relays the browse feed, so the endpoint value in
      // `AlertsStreamEndpoint` is held for that relay rather than for this map.
      GatewayServices.Alerts -> AlertsEndpoints.all,
      // One list, and the tenth service. `ConnectEndpoints.all` is the connector read and the three
      // operations — pause, resume and restart — published from the same object rather than from a second
      // one, because none of them is destructive: a paused connector is resumed and a restarted one
      // re-reads its own committed offsets, so ADR-045's plan → token → confirm does not apply and there
      // is no marker to group by. They are still writes, they still carry the CSRF header and an audit
      // record, and `MergedDocumentShapeSuite` asserts their count so that a fourth operation added to
      // `ConnectEndpoints.writes` and forgotten here is a failure rather than a silent omission.
      GatewayServices.Connect -> ConnectEndpoints.all,
      // One list, and the eleventh service. `KsqlEndpoints.all` is the object listing, the statement plan
      // and the statement apply; the push query is deliberately not here, for the alerts stream's reason —
      // `ContractRouting.derive` decodes and re-encodes an upstream's JSON and a push query is an event
      // stream. `KsqlStreamEndpoint` is held in the contract's JVM half for `KsqlStreamRoutes` to relay.
      //
      // The plan and the apply are published from the same object rather than a second one, although both
      // carry ADR-045 markers: unlike the topic service, ksqlDB has no *known* destructive operation to
      // group — the statement is whatever somebody typed, so the plan is a classification rather than a
      // second list. `MergedDocumentShapeSuite` counts the two writes for the connect entry's reason.
      GatewayServices.Ksql -> KsqlEndpoints.all
    )

  /** The identity service is **deliberately absent** from the map above, and must stay absent.
    *
    * Every other service's contract becomes a public route by being proxied: the prefix is rewritten and the
    * inputs are forwarded. A login cannot work that way. It is the moment a browser is given a session — a
    * new id, a new CSRF secret, a `Set-Cookie` — and all three of those live at the gateway, so a proxied
    * `/api/v1/identity/login` would answer with a principal in a JSON body and set no cookie: a login that
    * logs nobody in. Worse, it would be a *second* way to reach the identity service's endpoints, past the
    * session handling and past the CSRF check that `AuthRoutes` goes through.
    *
    * `AuthRoutes` serves `/api/v1/auth/...` itself and calls the identity service one hop inward, through the
    * very same published contract values (ADR-041 rule A4). Adding an entry here would not extend that; it
    * would undermine it.
    */
  def of(service: ServiceId): List[AnyEndpoint] = byService.getOrElse(service, Nil)

  /** Endpoints the gateway serves **itself**, as an aggregation, and must therefore not derive a proxy route
    * for.
    *
    * Keyed by the endpoint `name` the contract fixes rather than by its path, because the name is stable and
    * the path is a string the derivation is already deriving. There is exactly one entry in M1: the cluster
    * list, which the gateway answers with per-row status and its own last-known fallback. Two routes for one
    * path is a collision nobody sees in a route list, so the exclusion is data rather than an accident of
    * ordering.
    */
  val aggregated: Set[String] = Set("cluster.list")

  /** The endpoints of one service that the gateway proxies verbatim. */
  def proxied(service: ServiceId): List[AnyEndpoint] =
    of(service).filterNot(_.info.name.exists(aggregated.contains))
}
