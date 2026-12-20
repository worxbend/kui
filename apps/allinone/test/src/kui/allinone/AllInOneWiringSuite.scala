package kui.allinone

import java.net.{InetAddress, InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.std.CyclicBarrier
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import fs2.Stream
import io.opentelemetry.api.trace.SpanKind as OtelSpanKind
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.model.Uri
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.cluster.api.ClusterApi
import kui.cluster.app.ClusterServiceConfig
import kui.cluster.contract.ClusterWriteEndpoints
import kui.cluster.contract.dto.{AdminTuningWrite, ClusterSecurityWrite, ClusterWriteRequest}
import kui.config.{
  AlertThresholds,
  AlertsConfig,
  AuthConfig,
  ClusterConfig,
  ConsumersConfig,
  GatewayConfig,
  KuiConfig,
  MetricsConfig,
  MetricsSourceSettings,
  PrincipalKeyConfig,
  RegistryAuthConfig,
  SafeUrl,
  SchemaRegistrySettings,
  ServerConfig,
  StoreConfig,
  StreamingConfig,
  TopicsConfig,
  UpstreamServiceConfig,
  UrlPolicy
}
import kui.contracts.ErrorEnvelope
import kui.gateway.api.routing.ContractRouting
import kui.gateway.app.GatewayServer
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.http.KuiServer
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, Host, Port, PositiveInt, Secret, ServiceId, Subject, TopicName}
import kui.message.api.MessageApi
import kui.message.contract.{MessageMutationEndpoints, ProduceRequestDto}
import kui.observability.Telemetry
import kui.schema.api.SchemaApi
import kui.schema.contract.SchemaEndpoints
import kui.security.rbac.{DefaultRole, RbacPolicy}
import kui.security.{PrincipalCodec, SignedPrincipal}
import kui.serde.SerdeName
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** That the whole product can be assembled, served and taken down again, repeatedly.
  *
  * The all-in-one process is what a developer runs on a laptop and what a small installation runs in
  * production, so the properties asserted here are the ones that make it usable rather than the ones that
  * make it clever: it starts with no configuration at all, it exposes exactly one door, it can be started and
  * stopped without leaking anything, and it says out loud which configured keys it is not going to obey.
  */
final class AllInOneWiringSuite extends KuiIOSuite {

  private val ephemeral: ServerConfig = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/")

  private def wire(
      config: AllInOneConfig = AllInOneConfig.Default
  ): Resource[IO, (GatewayServer[IO], FakeStructuredLogger[IO])] =
    Resource
      .eval(FakeStructuredLogger[IO])
      .flatMap(logger => AllInOneWiring.resource[IO](config, Telemetry.noop[IO], logger).tupleRight(logger))

  /** The public path of every route the process would serve, which is the honest answer to "what does this
    * listener expose".
    *
    * `showShort` is no use for this: Tapir prints an endpoint's *name* when it has one, and every KUI
    * endpoint is named. `ContractRouting.pathSegments` reads the fixed path segments straight off the input
    * description instead, which is the same function the gateway itself uses to rewrite `/internal/v1` into
    * `/api/v1`, so this sees exactly what the router will.
    *
    * Both inputs have to be read, and it is worth saying why. A prefix applied with `prependIn` — which is
    * how `BasePath.prefixAll` puts `/api/v1` in front of the shared health endpoints — lands on the
    * *security* input, while the endpoint's own path stays on the ordinary one. Reading only the second would
    * report the gateway's `/api/v1/health/live` as a bare `/health/live`, which is exactly the unprefixed
    * service path the next test asserts is absent, and the test would fail on its own blind spot.
    */
  private def servedPaths(gateway: GatewayServer[IO]): List[String] =
    gateway.routes.map { route =>
      val segments =
        ContractRouting.pathSegments(route.securityInput) ++ ContractRouting.pathSegments(route.input)
      segments.mkString("/", "/", "")
    }

  test("startsAndServesEveryGatewayAndProxiedRoute") {
    wire().use { (gateway, _) =>
      val paths = servedPaths(gateway)

      IO {
        assert(paths.contains("/api/v1/info"), s"the gateway's own routes are missing from $paths")
        assert(paths.contains("/api/v1/capabilities"), s"the capability routes are missing from $paths")
        assert(
          paths.contains("/api/v1/clusters"),
          s"the in-process cluster service's route was not proxied; served $paths"
        )
        // The ninth service, and the reason a named path is asserted here rather than only a count. Adding
        // a service to `Services` above without wiring one changes this list not at all -- the roster is a
        // list of ids and the router is built from the clients -- so the case below that compares the two
        // catches a roster that is short and not a roster that is long. This is the other direction: a
        // path only the alerts service publishes, served by the one listener this process binds.
        //
        // `pathSegments` reads the FIXED segments off the endpoint's input, so a capture contributes
        // nothing: `clusters / {clusterId} / alerts / events` renders here as the string below. That is
        // also why it cannot be confused with any other service's route -- no other contract has an
        // `alerts` segment at all.
        assert(
          paths.contains("/api/v1/clusters/alerts/events"),
          s"the in-process alerts service's feed was not proxied; served $paths"
        )
        assert(
          paths.contains("/api/v1/clusters/alerts/stream"),
          s"the public alerts stream relay was not mounted; served $paths"
        )
        // The tenth service, asserted by a path only it publishes, for the reason the alerts feed
        // above is: adding an id to `Services` without wiring one changes nothing this list can see.
        // `pathSegments` reads the FIXED segments off the input, so `clusters / {clusterId} /
        // connect / connectors` renders as the string below, and no other contract has a `connect`
        // segment at all.
        //
        // There is no `connect` STREAM to assert beside it and that is a decision rather than an
        // omission: the Kafka Connect REST API publishes no change feed, so `services/connect` ships
        // no ADR-035 endpoint, the gateway has nothing to relay, and the screens poll (ADR-054 §5).
        // House rule 16 asks that a stream ship its relay; this is the other answer to it.
        assert(
          paths.contains("/api/v1/clusters/connect/connectors"),
          s"the in-process connect service's connector list was not proxied; served $paths"
        )
        // The eleventh service, asserted the same way and for the same reason, and it needs BOTH of
        // its paths named. ksqlDB is the second service in this process to publish an ADR-035 stream,
        // and a stream is not a proxied route: `ContractRouting.derive` decodes and re-encodes JSON,
        // so it cannot carry one, and the relay has to be mounted by hand the way the alerts stream's
        // is. Asserting only the object listing would leave a binary whose ksqlDB screens list streams
        // and whose push query opens a socket to a 404 -- which is precisely the state wave 6 shipped
        // the alerts stream in, with every suite green.
        assert(
          paths.contains("/api/v1/clusters/ksql/objects"),
          s"the in-process ksql service's object listing was not proxied; served $paths"
        )
        assert(
          paths.contains("/api/v1/clusters/ksql/stream"),
          s"the public ksql push-query relay was not mounted; served $paths"
        )
        assert(paths.contains("/api/v1/health/live"), s"the process's own probes are missing from $paths")
      }
    }
  }

  test("theWiredServiceListMatchesTheDeclaredOne") {
    // `AllInOneWiring.Services` is what the startup log names and what a reader checks against the roadmap.
    // Nothing forces it to agree with `services`, so this is what forces it.
    FakeStructuredLogger[IO].flatMap { logger =>
      AllInOneWiring
        .services[IO](
          ClusterServiceConfig.Default,
          clusters = Nil,
          topics = TopicsConfig.Default,
          consumers = ConsumersConfig.Default,
          streaming = StreamingConfig.Default,
          auth = AuthConfig.Default,
          rbac = RbacPolicy.Disabled,
          store = StoreConfig.Default,
          metrics = MetricsConfig.Default,
          alerts = AlertsConfig.Default,
          Telemetry.noop[IO],
          AllInOneFixture.principals,
          logger
        )
        .use(clients => IO(assertEquals(clients.all.map(_.service), AllInOneWiring.Services)))
    }
  }

  test("configOverloadOfServicesWiresEveryServiceAndEnforcesSchemaRbac") {
    val denyAllRbac = RbacPolicy(roles = Nil, defaultRole = Some(DefaultRole(Nil)))
    val config = AllInOneConfig.Default.copy(
      clusters = List(unmeasuredCluster),
      rbac = denyAllRbac
    )

    FakeStructuredLogger[IO].flatMap { logger =>
      AllInOneWiring
        .services[IO](
          config,
          Telemetry.noop[IO],
          AllInOneFixture.principals,
          logger,
          urlPolicy = Some(UrlPolicy.Strict)
        )
        .use { clients =>
          val schemaClient = clients.get(SchemaApi.Id).getOrElse(fail("missing schema client"))
          schemaClient
            .call(SchemaEndpoints.versions, (unmeasuredCluster.id, Subject.unsafe("orders-value")))(
              AllInOneFixture.context
            )
            .map { result =>
              assertEquals(clients.all.map(_.service), AllInOneWiring.Services)
              assertEquals(
                result.left.map(_.code),
                Left(ErrorCode.Forbidden),
                s"schema service must enforce config.rbac, got $result"
              )
            }
        }
    }
  }

  test("bindsExactlyOnePortAndMountsNoServiceRouteOnIt") {
    // "Services bind no listeners" is the ADR-005 requirement, and this is its checkable form. Counting
    // sockets would test the operating system; what actually has to hold is that the one listener this
    // process starts serves the gateway's public API and nothing a service publishes for the gateway's
    // private use. A service route that leaked onto this list would be reachable from a browser with no
    // signed principal in front of it — which is the outcome `ARCHITECTURE.md` §14 forbids.
    wire().use { (gateway, _) =>
      val paths = servedPaths(gateway)

      IO {
        assert(
          !paths.exists(_.startsWith("/internal/")),
          s"a service's internal routes were mounted on the public listener: $paths"
        )
        assertEquals(
          paths.count(_ == "/health/live"),
          0,
          "a service's unprefixed health path must not be mounted; only the gateway's /api/v1 one is"
        )
      }
    }
  }

  test("isResourceSafe") {
    // Three complete start-and-stop cycles, each binding a real listener on an ephemeral port. A resource
    // that leaked a fiber, a background poller or a bound socket would fail the second or third round
    // rather than the first, which is why once is not enough.
    def cycle: IO[Int] =
      FakeStructuredLogger[IO].flatMap { logger =>
        AllInOneWiring
          .resource[IO](AllInOneConfig.Default, Telemetry.noop[IO], logger)
          .flatMap(gateway =>
            KuiServer.resource[IO](ephemeral, gateway.routes, gateway.interceptors, logger, 10.millis)
          )
          .use(binding => IO.pure(binding.port))
      }

    cycle.replicateA(3).timeout(60.seconds).map { ports =>
      assert(ports.forall(_ > 0), s"every cycle must bind a real port, got $ports")
    }
  }

  test("warnsThatPrincipalKeysAreIgnored") {
    wire(configuredForTheOtherDeploymentShape).use { (_, logger) =>
      logger.entries.map { entries =>
        val warnings = entries.filter(_.level == "warn").map(_.message)
        assert(
          warnings.exists(_.startsWith("kui.gateway.principalKeys is ignored in all-in-one mode")),
          s"the ignored signing keys must be reported; warnings were $warnings"
        )
        assert(
          warnings.exists(_.startsWith("kui.gateway.services is ignored in all-in-one mode")),
          s"the ignored upstream addresses must be reported; warnings were $warnings"
        )
      }
    }
  }

  test("saysNothingAboutKeysThatWereNotConfigured") {
    // The other half of the previous case. A warning that appears whatever the configuration says is a
    // warning everybody learns to scroll past, and then the one that mattered goes unread too.
    wire().use { (_, logger) =>
      logger.entries.map { entries =>
        val warnings = entries.filter(_.level == "warn").map(_.message)
        assert(
          !warnings.exists(_.contains("is ignored in all-in-one mode")),
          s"nothing was configured, so nothing should be reported as ignored; got $warnings"
        )
      }
    }
  }

  test("statesItsUnsignedPrincipalsOnceInTheStructuredLogRatherThanOnStderr") {
    // In-process calls carry an unsigned principal, which is correct in one process and must be said once
    // in the log the deployment ships. It used to be a bare stderr line outside that log, which a JSON log
    // collector either dropped or could not parse.
    FakeStructuredLogger[IO].flatMap { logger =>
      for {
        _ <- AllInOneWiring.inProcessPrincipals[IO](logger)
        entries <- logger.entries
      } yield assertEquals(
        entries.filter(_.message == PrincipalCodec.InProcessWarning).map(_.level),
        List("warn"),
        entries.toString
      )
    }
  }

  test("theWiredProcessStatesItsUnsignedPrincipalsExactlyOnce") {
    wire().use { (_, logger) =>
      logger.entries.map { entries =>
        assertEquals(entries.count(_.message == PrincipalCodec.InProcessWarning), 1, entries.toString)
      }
    }
  }

  test("startupLogNamesTheDeploymentShapeAndTheServices") {
    // The first line of a KUI log has to answer "which of the two shapes am I looking at", because almost
    // every other question a reader has depends on the answer.
    FakeStructuredLogger[IO].flatMap { logger =>
      AllInOneWiring
        .startupLog[IO](logger, AllInOneConfig.Default, Instant.parse("2026-09-03T10:11:12Z"))
        .flatMap(_ => logger.entries)
        .map { entries =>
          val context = entries.headOption.map(_.context).getOrElse(Map.empty)
          assertEquals(context.get("deployment"), Some("all-in-one"))
          // Ten services now, and this string has broken every time one was added -- which is what it
          // is for. It is the first line of a KUI log and the one a reader checks against the roadmap
          // to find out which milestone's services are actually in the binary they are running.
          val expected = "alerts,cluster,connect,consumer,identity,ksql,message,metrics,schema,topic"
          assertEquals(context.get("services"), Some(expected))
        }
    }
  }

  test("theMetricsSectionSurvivesTheSliceRatherThanBecomingItsDefault") {
    // The shape of the defect this closes is the one `kui.clusters[]` already had: a section that loads,
    // and a slice that quietly drops it. This case is about the slice only, which its name says and which
    // is half the journey: `AllInOneConfig.from` is one of the two places the section can be lost. The
    // other is the wiring's call, and it is gated by the case below — this one passes whatever `resource`
    // does with the value, which is exactly why it was not enough on its own.
    val configured = MetricsConfig.Default.copy(
      sources = Map(
        ClusterId.unsafe("prod-eu") -> MetricsSourceSettings(SafeUrl.unsafe("http://exporter:9404/metrics"))
      )
    )

    assertEquals(AllInOneConfig.from(KuiConfig.Default.copy(metrics = configured)).metrics, configured)
    // And the default is still the default, so a deployment that configured nothing is not made to look
    // like one that configured something.
    assertEquals(AllInOneConfig.Default.metrics, MetricsConfig.Default)
  }

  test("theConfiguredMetricsSectionReachesTheMetricsServiceAndNotJustTheSlice") {
    // The seam, mounted rather than composed. `AllInOneWiring.resource` is what the process runs, and the
    // only thing between the operator's `kui.metrics` and the metrics service is the argument `resource`
    // passes to `services`. Replacing it with `MetricsConfig.Default` — the defect this repository already
    // shipped once — leaves every other case in this file green, including the slice case above, because
    // none of them mounts the wiring with a configured section and then asks what the service made of it.
    //
    // What is asserted is the start-up line, and it is worth saying why that rather than the capability
    // row. `MetricsCapabilities.stateOf` puts the distinction in `reason`, and neither `CapabilityState`
    // nor `Section` carries a reason for `not_configured` on the wire — both encode that case as the
    // status alone — so the gateway's public API genuinely cannot tell the two situations apart today.
    // The start-up log is where the product does tell them apart, and it is the one an operator reads
    // when the answer they get is "nothing is configured" and their YAML says otherwise (ADR-005's
    // say-which-keys-are-ignored rule). It is produced inside `MetricsWiring` from the section that
    // crossed the seam, so it cannot be true of a wiring that dropped it.
    wire(configuredWithAMetricsSource).use { (_, logger) =>
      logger.entries.map { entries =>
        val declared = entries.flatMap(_.context.get("metrics.declaredSources"))

        assertEquals(
          declared,
          List("prod-eu"),
          s"the metrics service was not told which cluster configures a source; entries were $entries"
        )
      }
    }
  }

  test("aDeploymentThatConfiguredNoMetricsSourceIsNotMadeToLookLikeOneThatDid") {
    // The other half, and the reason the case above cannot be satisfied by always reporting a source: a
    // deployment that configured nothing has to keep saying so. This is the sentence that is true of every
    // stack in the repository today, and it is INFO rather than WARN because nothing is wrong.
    wire(AllInOneConfig.Default.copy(clusters = List(unmeasuredCluster))).use { (_, logger) =>
      logger.entries.map { entries =>
        assertEquals(
          entries.flatMap(_.context.get("metrics.declaredSources")),
          Nil,
          s"nothing configured a metrics source, so nothing should be reported as declaring one: $entries"
        )
        assert(
          entries.exists(_.message.startsWith("no cluster configures kui.metrics.sources")),
          s"the no-source sentence is what a card's 'not measured' rendering rests on; got $entries"
        )
      }
    }
  }

  test("theAlertsSectionSurvivesTheSliceRatherThanBecomingItsDefault") {
    // The twin of the metrics case above, and it exists because the alerts section fails MORE quietly than
    // the metrics one. A dropped `kui.metrics` makes a configured deployment report `not_configured`, which
    // an operator eventually argues with. A dropped `kui.alerts` changes no status anywhere: the feed still
    // answers `ok`, the rules still run, and the thresholds are silently the shipped defaults instead of
    // the ones somebody wrote -- so a cluster deliberately tuned to tolerate a migration starts opening
    // events again and nothing in the product says why.
    //
    // This closes the slice half of the journey and only that half, which its name says. The other half --
    // the argument `resource` passes to `services` -- is the case below, and it could not be written until
    // `AllInOneWiring.logAlertThresholds` existed: `AlertsWiring` still writes no start-up line naming what
    // it was configured with, so before that line a wiring that handed it `AlertsConfig.Default` produced a
    // process indistinguishable from a correct one until a threshold was crossed against a real broker.
    val configured = AlertsConfig.Default.copy(
      retention = 36.hours,
      thresholds = AlertThresholds.Default.copy(diskUsedWarningPercent = 55)
    )

    assertEquals(AllInOneConfig.from(KuiConfig.Default.copy(alerts = configured)).alerts, configured)
    // And the default is still the default, so a deployment that configured nothing is not made to look
    // like one that tuned something.
    assertEquals(AllInOneConfig.Default.alerts, AlertsConfig.Default)
  }

  test("theConfiguredAlertsSectionReachesTheAlertRulesAndNotJustTheSlice") {
    // The seam, mounted rather than composed, and the twin of the metrics case above. `resource` is what
    // the process runs, and the only thing between the operator's `kui.alerts` and the rules is the
    // argument it passes to `services`. Replacing it with `AlertsConfig.Default` -- which is what this
    // wiring did for a whole wave with nothing observing it -- leaves every other case in this file green,
    // including the slice case above, because none of them mounts the wiring with a tuned section and then
    // asks what the process made of it.
    //
    // EVERY FIELD OF THE LINE AND NOT ONE OF THEM. Asserting only the disk threshold was measured to
    // leave the other six replaceable by a constant with `./mill apps.allinone.test` green -- which is the
    // same shape of hole one level down as the one this case exists to close, and a threshold that reached
    // the rules while `rebalanceDuration` did not is exactly as silent as the whole section being dropped.
    // The fixture therefore moves all seven values off their defaults, so no default can satisfy any of
    // them. `alerts.source` is asserted beside them, because a line that reported the right numbers under
    // the wrong provenance would be the same defect again.
    wire(configuredWithTunedAlertThresholds).use { (_, logger) =>
      logger.entries.map { entries =>
        def logged(field: String): List[String] = entries.flatMap(_.context.get(field))

        assertEquals(logged("alerts.source"), List("kui.alerts"), clue = entries)
        assertEquals(logged("alerts.retention"), List("36 hours"), clue = entries)
        assertEquals(logged("alerts.evaluationInterval"), List("17 seconds"), clue = entries)
        assertEquals(logged("alerts.offlinePartitions"), List("3"), clue = entries)
        assertEquals(logged("alerts.underReplicatedPartitions"), List("7"), clue = entries)
        assertEquals(logged("alerts.rebalanceDuration"), List("11 minutes"), clue = entries)
        assertEquals(logged("alerts.diskUsedWarningPercent"), List("55"), clue = entries)
        assertEquals(logged("alerts.diskUsedCriticalPercent"), List("66"), clue = entries)
      }
    }
  }

  test("aDeploymentThatTunedNothingIsNotMadeToLookLikeOneThatDid") {
    // The other half, and the reason the case above cannot be satisfied by always claiming a tuned section:
    // the default deployment -- the quickstart, the demonstration, every stack in this repository that
    // writes no `kui.alerts` -- has to keep saying so. Both are true of `AlertsConfig.Default` and only one
    // is true of a wiring that lost the section.
    wire().use { (_, logger) =>
      logger.entries.map { entries =>
        def logged(field: String): List[String] = entries.flatMap(_.context.get(field))

        assertEquals(logged("alerts.source"), List("shipped defaults"), clue = entries)
        // The values are printed here too, and are asserted against the constants rather than against
        // literals: an operator comparing a tuned deployment with an untuned one reads both lines, so a
        // line that named the provenance and printed nothing would answer half the question.
        assertEquals(logged("alerts.retention"), List(AlertsConfig.DefaultRetention.toString), clue = entries)
        assertEquals(
          logged("alerts.evaluationInterval"),
          List(AlertsConfig.DefaultEvaluationInterval.toString),
          clue = entries
        )
        assertEquals(
          logged("alerts.diskUsedWarningPercent"),
          List(AlertThresholds.DefaultDiskUsedWarningPercent.toString),
          clue = entries
        )
      }
    }
  }

  test("aDeploymentThatTunedOnlyRetentionIsStillReadingItsOwnFile") {
    // THE PROVENANCE FLAG, WHICH IS THE ONE FIELD OF THIS LINE NOTHING LOOKED AT. The two cases above
    // exercise `alerts.source` at the only two points where `alerts != AlertsConfig.Default` and
    // `alerts.thresholds != AlertThresholds.Default` agree: everything tuned, and nothing tuned. Between
    // them sits the deployment that wrote a `kui.alerts` section containing no threshold at all --
    // retention, or the evaluation interval, or both -- and it is not a hypothetical shape:
    // `AlertsConfig` has five thresholds and two fields beside them, and "keep the events for three days"
    // is the first thing anybody changes.
    //
    // Measured before this case existed: `alerts != AlertsConfig.Default` ->
    // `alerts.thresholds != AlertThresholds.Default` left `./mill apps.allinone.test` at 3821/3821
    // SUCCESS. Under that mutation this operator reads "no kui.alerts section; the alert rules use the
    // shipped default thresholds" printed in the same line as their own 36-hour retention -- a line that
    // contradicts itself, and the one line in the process whose whole job is to say whose numbers these
    // are. Wave 7 closed the context map to all eight fields and left the flag that interprets them open.
    val retentionOnly = AllInOneConfig.Default.copy(
      clusters = List(unmeasuredCluster),
      alerts = AlertsConfig.Default.copy(retention = 36.hours)
    )

    wire(retentionOnly).use { (_, logger) =>
      logger.entries.map { entries =>
        def logged(field: String): List[String] = entries.flatMap(_.context.get(field))

        assertEquals(logged("alerts.source"), List("kui.alerts"), clue = entries)
        // The sentence as well as the field, because the flag drives both and an operator reads the
        // sentence first. Asserted as the whole message so that a line rewritten to hedge -- "possibly
        // tuned" -- is a change somebody has to make here on purpose.
        assertEquals(
          entries.filter(_.context.contains("alerts.source")).map(_.message),
          List("alert thresholds taken from kui.alerts"),
          clue = entries
        )
        // And the thresholds beside it really are the shipped ones, which is what makes this the middle
        // case rather than a third copy of the tuned one: the provenance is `kui.alerts` while every
        // number on the line is a default, and nothing about that is a contradiction.
        assertEquals(logged("alerts.retention"), List("36 hours"), clue = entries)
        assertEquals(
          logged("alerts.diskUsedWarningPercent"),
          List(AlertThresholds.DefaultDiskUsedWarningPercent.toString),
          clue = entries
        )
      }
    }
  }

  /** One cluster, so that the metrics service has a row to have an answer about.
    *
    * `ConfiguredClusterSources.profilesOf` maps over `kui.clusters[]`, so a deployment with no cluster
    * reports nothing about metrics whatever `kui.metrics.sources` says — which would make the two cases above
    * pass for the wrong reason. Nothing here contacts the broker: the address exists to be a legal
    * `ClusterConfig`, and the metrics section is keyed by this cluster's id.
    */
  private val unmeasuredCluster: ClusterConfig =
    ClusterConfig(
      id = ClusterId.unsafe("prod-eu"),
      name = "Production EU",
      bootstrapServers = BootstrapServers.unsafe("localhost:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default
    )

  /** The same deployment, with an exporter written against that cluster — an operator's own YAML. */
  private val configuredWithAMetricsSource: AllInOneConfig =
    AllInOneConfig.Default.copy(
      clusters = List(unmeasuredCluster),
      metrics = MetricsConfig.Default.copy(
        sources = Map(
          unmeasuredCluster.id -> MetricsSourceSettings(SafeUrl.unsafe("http://exporter:9404/metrics"))
        )
      )
    )

  /** A deployment whose operator tuned the alert thresholds — the migration case ADR-053 describes.
    *
    * EVERY value is moved off its default, and that is the whole design of the fixture: a field left at
    * `AlertsConfig.Default`'s value is a field the case above cannot tell apart from a wiring that dropped
    * the section, so it would be asserted and gated by nothing. Each value is also inside the bounds
    * `libs/config` enforces — 36h is within the 1h..90d retention window, 17s within 5s..1h, 11 minutes
    * within 10s..1h, and 66 stays above the 55 warning, which the loader requires.
    */
  private val configuredWithTunedAlertThresholds: AllInOneConfig =
    AllInOneConfig.Default.copy(
      clusters = List(unmeasuredCluster),
      alerts = AlertsConfig(
        retention = 36.hours,
        evaluationInterval = 17.seconds,
        thresholds = AlertThresholds(
          offlinePartitions = 3,
          underReplicatedPartitions = 7,
          rebalanceDuration = 11.minutes,
          diskUsedWarningPercent = 55,
          diskUsedCriticalPercent = 66
        )
      )
    )

  /** A configuration written for the distributed deployment and handed to this one by mistake — which is
    * exactly what happens when someone points the all-in-one image at `deployment/compose/kui.yaml`.
    */
  private val configuredForTheOtherDeploymentShape: AllInOneConfig =
    AllInOneConfig.Default.copy(
      gateway = GatewayConfig.Default.copy(
        services = Map(
          ServiceId.unsafe("cluster") -> UpstreamServiceConfig(
            SafeUrl.unsafe("http://kui-cluster:8080"),
            10.seconds,
            PositiveInt.unsafe(32)
          )
        ),
        principalKeys = List(
          PrincipalKeyConfig("compose-1", Secret("a-key-long-enough-for-hs256-signing"), Instant.EPOCH)
        )
      )
    )

  private def loopbackRegistryServer: Resource[IO, (Int, AtomicInteger)] =
    for {
      pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(exec =>
        IO.blocking(exec.shutdownNow()).void
      )
      arrived <- Resource.eval(IO.delay(new AtomicInteger(0)))
      server <- Resource.make(
        IO.blocking {
          val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          running.setExecutor(pool)
          running.createContext(
            "/",
            (exchange: HttpExchange) => {
              val _ = exchange.getRequestBody.readAllBytes()
              val _ = arrived.incrementAndGet()
              val body = """{"error_code":40401,"message":"Subject not found"}""".getBytes(
                StandardCharsets.UTF_8
              )
              exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
              exchange.sendResponseHeaders(404, body.length.toLong)
              exchange.getResponseBody.write(body)
              exchange.close()
            }
          )
          running.start()
          running
        }
      )(running => IO.blocking(running.stop(0)))
    } yield (server.getAddress.getPort, arrived)

  private def loopbackTcpListener: Resource[IO, (Int, AtomicInteger)] =
    Resource
      .make(
        IO.blocking {
          val server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress)
          val accepted = new AtomicInteger(0)
          val thread = new Thread(
            () =>
              try
                while !server.isClosed do {
                  val client = server.accept()
                  val _ = accepted.incrementAndGet()
                  client.close()
                }
              catch { case _: Throwable => () },
            "allinone-urlpolicy-probe-acceptor"
          )
          thread.setDaemon(true)
          thread.start()
          (server, accepted)
        }
      ) { case (server, _) => IO.blocking(server.close()) }
      .map { case (server, accepted) =>
        (server.getLocalPort, accepted)
      }

  test("explicit UrlPolicy is honored by both ClusterWiring probe and MessageWiring in AllInOneWiring") {
    val produceReq = ProduceRequestDto(
      partition = None,
      key = None,
      value = Some("""{"id":1}"""),
      headers = Nil,
      keySerde = None,
      valueSerde = Some(SerdeName.SchemaRegistry.value),
      count = 1
    )

    def probeRequest(port: Int): ClusterWriteRequest =
      ClusterWriteRequest(
        name = "Loopback Probe",
        readOnly = false,
        bootstrapServers = s"127.0.0.1:$port",
        security = ClusterSecurityWrite("PLAINTEXT", None, None, None, None, None, verifyHostname = true),
        properties = Map.empty,
        admin = AdminTuningWrite(timeoutMs = 300L, batchSize = 50, parallelism = 2)
      )

    (loopbackRegistryServer, loopbackTcpListener).tupled.use {
      case ((registryPort, registryHits), (tcpPort, tcpHits)) =>
        val clusterWithLoopbackRegistry = unmeasuredCluster.copy(
          bootstrapServers = BootstrapServers.unsafe("127.0.0.1:1"),
          admin = AdminTuning.default.copy(requestTimeout = 100.millis, apiTimeout = 200.millis),
          schemaRegistry = Some(
            SchemaRegistrySettings(
              urls = NonEmptyList.one(SafeUrl.unsafe(s"http://127.0.0.1:$registryPort")),
              auth = RegistryAuthConfig.Anonymous,
              callTimeout = 1.second
            )
          )
        )
        val config = AllInOneConfig.Default.copy(
          server = ephemeral,
          gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
          clusters = List(clusterWithLoopbackRegistry)
        )

        def runUnder(policy: UrlPolicy): IO[(Boolean, Int, Int)] =
          FakeStructuredLogger[IO].flatMap { logger =>
            val hitsBeforeRegistry = registryHits.get()
            val hitsBeforeTcp = tcpHits.get()
            AllInOneWiring
              .services[IO](
                config,
                Telemetry.noop[IO],
                AllInOneFixture.principals,
                logger,
                urlPolicy = Some(policy)
              )
              .use { clients =>
                val clusterClient = clients.get(ClusterApi.Id).getOrElse(fail("missing cluster client"))
                val messageClient = clients.get(MessageApi.Id).getOrElse(fail("missing message client"))
                for {
                  _ <- clusterClient.call(ClusterWriteEndpoints.probe, ("csrf", probeRequest(tcpPort)))(
                    AllInOneFixture.context
                  )
                  _ <- messageClient.call(
                    MessageMutationEndpoints.produce,
                    ("csrf", clusterWithLoopbackRegistry.id, TopicName.unsafe("orders"), produceReq)
                  )(AllInOneFixture.context)
                  entries <- logger.entries
                } yield (
                  entries.exists(_.message == "connectivity probe refused by URL policy"),
                  tcpHits.get() - hitsBeforeTcp,
                  registryHits.get() - hitsBeforeRegistry
                )
              }
          }

        for {
          strictOutcome <- runUnder(UrlPolicy.Strict)
          devOutcome <- runUnder(UrlPolicy.Dev)
          // Also verify AllInOneWiring.resource threads explicit UrlPolicy.Strict into the HTTP gateway.
          resourcePolicyRefused <- FakeStructuredLogger[IO].flatMap { logger =>
            val tcpBefore = tcpHits.get()
            (for {
              gateway <- AllInOneWiring
                .resource[IO](config, Telemetry.noop[IO], logger, urlPolicy = Some(UrlPolicy.Strict))
              binding <- KuiServer.resource[IO](
                ephemeral,
                gateway.routes,
                gateway.interceptors,
                logger,
                gracefulShutdown = 10.millis
              )
              backend <- HttpClientFs2Backend.resource[IO]()
            } yield (binding, backend)).use { case (binding, backend) =>
              val baseUrl = s"http://localhost:${binding.port}"
              for {
                seed <- basicRequest
                  .get(Uri.unsafeParse(s"$baseUrl/api/v1/auth/me"))
                  .response(asStringAlways)
                  .send(backend)
                cookieHeader = seed
                  .headers("Set-Cookie")
                  .map(_.takeWhile(_ != ';'))
                  .find(_.startsWith("kui_session="))
                  .getOrElse(fail(s"missing session cookie: ${seed.headers("Set-Cookie")}"))
                csrf = io.circe.parser
                  .parse(seed.body)
                  .flatMap(_.hcursor.get[String]("csrfToken"))
                  .fold(err => fail(s"missing csrfToken in ${seed.body}: $err"), identity)
                body = io.circe.Printer.noSpaces
                  .print(io.circe.syntax.EncoderOps(probeRequest(tcpPort)).asJson)
                _ <- basicRequest
                  .post(Uri.unsafeParse(s"$baseUrl/api/v1/clusters/connection-test"))
                  .header("Cookie", cookieHeader)
                  .header(kui.contracts.HttpHeaders.Csrf, csrf)
                  .contentType("application/json")
                  .body(body)
                  .response(asStringAlways)
                  .send(backend)
                entries <- logger.entries
              } yield (
                entries.exists(_.message == "connectivity probe refused by URL policy"),
                tcpHits.get() - tcpBefore
              )
            }
          }
        } yield {
          strictOutcome match {
            case (probeRefused, strictTcpHits, strictRegistryHits) =>
              assert(probeRefused, "expected ClusterWiring probe to refuse loopback under UrlPolicy.Strict")
              assertEquals(strictTcpHits, 0, "probe must not dial loopback socket under UrlPolicy.Strict")
              assertEquals(
                strictRegistryHits,
                0,
                "MessageWiring must not dial loopback Schema Registry under UrlPolicy.Strict"
              )
          }
          devOutcome match {
            case (probeRefused, devTcpHits, devRegistryHits) =>
              assert(!probeRefused, "ClusterWiring probe must allow loopback under UrlPolicy.Dev")
              assert(devTcpHits > 0, "expected ClusterWiring probe to dial loopback under UrlPolicy.Dev")
              assert(
                devRegistryHits > 0,
                "expected MessageWiring to dial loopback Schema Registry under UrlPolicy.Dev"
              )
          }
          resourcePolicyRefused match {
            case (probeRefused, strictTcpHits) =>
              assert(
                probeRefused,
                "expected AllInOneWiring.resource(..., Some(UrlPolicy.Strict)) to refuse loopback probe"
              )
              assertEquals(strictTcpHits, 0)
          }
        }
    }
  }

  test("positional services overload preserves cluster.urlPolicy instead of overwriting from sys.env") {
    val produceReq = ProduceRequestDto(
      partition = None,
      key = None,
      value = Some("""{"id":1}"""),
      headers = Nil,
      keySerde = None,
      valueSerde = Some(SerdeName.SchemaRegistry.value),
      count = 1
    )

    def probeRequest(port: Int): ClusterWriteRequest =
      ClusterWriteRequest(
        name = "Positional Probe",
        readOnly = false,
        bootstrapServers = s"127.0.0.1:$port",
        security = ClusterSecurityWrite("PLAINTEXT", None, None, None, None, None, verifyHostname = true),
        properties = Map.empty,
        admin = AdminTuningWrite(timeoutMs = 300L, batchSize = 50, parallelism = 2)
      )

    (loopbackRegistryServer, loopbackTcpListener).tupled.use {
      case ((registryPort, registryHits), (tcpPort, tcpHits)) =>
        val clusterWithLoopbackRegistry = unmeasuredCluster.copy(
          bootstrapServers = BootstrapServers.unsafe("127.0.0.1:1"),
          admin = AdminTuning.default.copy(requestTimeout = 100.millis, apiTimeout = 200.millis),
          schemaRegistry = Some(
            SchemaRegistrySettings(
              urls = NonEmptyList.one(SafeUrl.unsafe(s"http://127.0.0.1:$registryPort")),
              auth = RegistryAuthConfig.Anonymous,
              callTimeout = 1.second
            )
          )
        )

        def runPositional(policy: UrlPolicy): IO[(Boolean, Int, Int)] =
          FakeStructuredLogger[IO].flatMap { logger =>
            val hitsBeforeRegistry = registryHits.get()
            val hitsBeforeTcp = tcpHits.get()
            val clusterCfg = ClusterServiceConfig.Default.copy(
              server = ephemeral,
              clusters = List(clusterWithLoopbackRegistry),
              urlPolicy = policy
            )
            AllInOneWiring
              .services[IO](
                cluster = clusterCfg,
                clusters = List(clusterWithLoopbackRegistry),
                topics = TopicsConfig.Default,
                consumers = ConsumersConfig.Default,
                streaming = StreamingConfig.Default,
                auth = AuthConfig.Default,
                rbac = RbacPolicy.Disabled,
                store = StoreConfig.Default,
                metrics = MetricsConfig.Default,
                alerts = AlertsConfig.Default,
                telemetry = Telemetry.noop[IO],
                principals = AllInOneFixture.principals,
                logger = logger
              )
              .use { clients =>
                val clusterClient = clients.get(ClusterApi.Id).getOrElse(fail("missing cluster client"))
                val messageClient = clients.get(MessageApi.Id).getOrElse(fail("missing message client"))
                for {
                  _ <- clusterClient.call(ClusterWriteEndpoints.probe, ("csrf", probeRequest(tcpPort)))(
                    AllInOneFixture.context
                  )
                  _ <- messageClient.call(
                    MessageMutationEndpoints.produce,
                    ("csrf", clusterWithLoopbackRegistry.id, TopicName.unsafe("orders"), produceReq)
                  )(AllInOneFixture.context)
                  entries <- logger.entries
                } yield (
                  entries.exists(_.message == "connectivity probe refused by URL policy"),
                  tcpHits.get() - hitsBeforeTcp,
                  registryHits.get() - hitsBeforeRegistry
                )
              }
          }

        for {
          strictOutcome <- runPositional(UrlPolicy.Strict)
          devOutcome <- runPositional(UrlPolicy.Dev)
        } yield {
          assert(strictOutcome._1, "positional services must preserve cluster.urlPolicy = UrlPolicy.Strict")
          assertEquals(strictOutcome._2, 0)
          assertEquals(strictOutcome._3, 0)
          assert(!devOutcome._1, "positional services must preserve cluster.urlPolicy = UrlPolicy.Dev")
          assert(devOutcome._2 > 0)
          assert(devOutcome._3 > 0)
        }
    }
  }

  test(
    "assembleWithProfiles tears down all 9 sibling services concurrently while preserving outer lifecycle order"
  ) {
    val siblingIds = AllInOneWiring.Services.filterNot(_ == ClusterApi.Id)
    assertEquals(siblingIds.size, 9)

    def dummyClient(id: ServiceId): ServiceClient[IO] =
      new ServiceClient[IO] {
        val service: ServiceId = id
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }

    val perServiceRelease = 5.seconds

    val program = for {
      events <- Ref.of[IO, List[String]](Nil)
      barrier <- CyclicBarrier[IO](siblingIds.size)
      record = (event: String) => events.update(_ :+ event)
      clusterRes = Resource.make(record("cluster:acquire").as(ClusterApi.Id))(_ =>
        record("cluster:release-start") *> record("cluster:released")
      )
      profilesRes = (_: ServiceId) =>
        Resource.make(record("profiles:acquire").as("profiles"))(_ =>
          record("profiles:release-start") *> record("profiles:released")
        )
      siblingsRes = (_: String) =>
        siblingIds.map { id =>
          Resource.make(record(s"sibling:${id.value}:acquire").as(dummyClient(id)))(_ =>
            record(s"sibling:${id.value}:release-start") *>
              // All 9 sibling finalizers must run concurrently to cross this barrier;
              // sequential teardown would deadlock and exceed AllInOne.DrainTimeout (15s).
              barrier.await *>
              IO.sleep(perServiceRelease) *>
              record(s"sibling:${id.value}:released")
          )
        }
      wired = AllInOneWiring
        .assembleWithProfiles[IO, ServiceId, String](
          acquireCluster = clusterRes,
          clusterClientOf = dummyClient,
          acquireProfiles = profilesRes,
          siblingResources = siblingsRes
        )
        .flatMap { case (clients, _) =>
          Resource.make(record("gateway:acquire").as(clients))(_ =>
            record("gateway:release-start") *> record("gateway:released")
          )
        }
      startShutdown <- Ref.of[IO, scala.concurrent.duration.FiniteDuration](0.seconds)
      wiredIds <- wired.use(clients => IO.monotonic.flatMap(startShutdown.set).as(clients.all.map(_.service)))
      endShutdown <- IO.monotonic
      startedAt <- startShutdown.get
      log <- events.get
    } yield (wiredIds, endShutdown - startedAt, log)

    TestControl.executeEmbed(program).map { case (wiredIds, teardownElapsed, log) =>
      assertEquals(wiredIds, AllInOneWiring.Services)
      assertEquals(
        teardownElapsed,
        perServiceRelease,
        s"parallel teardown of 9 siblings must take max(release_i)=$perServiceRelease (< ${AllInOne.DrainTimeout}), got $teardownElapsed"
      )
      assert(teardownElapsed < AllInOne.DrainTimeout)

      val gatewayReleased = log.indexOf("gateway:released")
      val siblingReleaseStarts = siblingIds.map(id => log.indexOf(s"sibling:${id.value}:release-start"))
      val siblingReleased = siblingIds.map(id => log.indexOf(s"sibling:${id.value}:released"))
      val profilesReleaseStart = log.indexOf("profiles:release-start")
      val profilesReleased = log.indexOf("profiles:released")
      val clusterReleaseStart = log.indexOf("cluster:release-start")

      assert(gatewayReleased >= 0, s"missing gateway:released in $log")
      assert(
        siblingReleaseStarts.forall(_ > gatewayReleased),
        s"gateway must finish stopping before any sibling starts stopping: $log"
      )
      assert(
        siblingReleased.forall(_ < profilesReleaseStart),
        s"all 9 siblings must finish stopping before collectorProfiles stops: $log"
      )
      assert(
        profilesReleased < clusterReleaseStart,
        s"collectorProfiles must finish stopping before clusterService stops: $log"
      )
    }
  }

  test("composeConcurrently handles empty and singleton resource lists cleanly") {
    for {
      empty <- AllInOneWiring.composeConcurrently[IO, Int](Nil).use(IO.pure)
      single <- AllInOneWiring.composeConcurrently[IO, Int](List(Resource.pure[IO, Int](42))).use(IO.pure)
    } yield {
      assertEquals(empty, Nil)
      assertEquals(single, List(42))
    }
  }

  test("warnsWhenClusterProfilesEndpointIsConfiguredInAllInOneMode") {
    val withClusterProfiles = AllInOneConfig.Default.copy(
      topics = TopicsConfig.Default.copy(
        clusterProfiles = Some(
          kui.config.ProfileClientConfig(
            url = SafeUrl.unsafe("http://kui-cluster:8081"),
            pollInterval = 60.seconds,
            requestTimeout = 5.seconds,
            reconnectBackoff = 1.second,
            maxReconnectBackoff = 30.seconds,
            startupTimeout = 10.seconds
          )
        )
      )
    )

    assert(withClusterProfiles.hasIgnoredClusterProfiles)
    assert(!AllInOneConfig.Default.hasIgnoredClusterProfiles)

    wire(withClusterProfiles).use { (_, logger) =>
      logger.entries.map { entries =>
        val warnings = entries.filter(_.level == "warn").map(_.message)
        assert(
          warnings.contains(AllInOneWiring.IgnoredClusterProfiles),
          s"expected IgnoredClusterProfiles warning, got: $warnings"
        )
      }
    }
  }

  test("AllInOneConfig.toKuiConfig preserves every section carried by AllInOneConfig") {
    val full = KuiConfig(
      server = ephemeral,
      gateway = configuredForTheOtherDeploymentShape.gateway,
      telemetry = kui.config.TelemetryConfig.Default,
      store = StoreConfig.Default,
      topics = TopicsConfig.Default.copy(
        internalPrefix = "_",
        defaultSearchMode = kui.kernel.search.SearchMode.Fts,
        defaultPageSize = kui.kernel.PageSize.unsafe(10),
        maxPageSize = kui.kernel.PageSize.unsafe(50)
      ),
      consumers = ConsumersConfig.Default.copy(refreshInterval = 15.seconds),
      streaming = StreamingConfig.Default.copy(cursorKey = Some(Secret("0123456789abcdef0123456789abcdef"))),
      clusters = List(unmeasuredCluster),
      auth = AuthConfig.Default,
      rbac = RbacPolicy(roles = Nil, defaultRole = Some(DefaultRole(Nil))),
      metrics = configuredWithAMetricsSource.metrics,
      alerts = configuredWithTunedAlertThresholds.alerts
    )

    assertEquals(AllInOneConfig.from(full).toKuiConfig, full)
  }

  test("all-in-one gateway enforces kui.topics.maxPageSize end-to-end") {
    val config = AllInOneConfig.Default.copy(
      server = ephemeral,
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      clusters = List(unmeasuredCluster),
      topics = TopicsConfig.Default.copy(
        defaultPageSize = kui.kernel.PageSize.unsafe(5),
        maxPageSize = kui.kernel.PageSize.unsafe(10)
      )
    )

    FakeStructuredLogger[IO].flatMap { logger =>
      (for {
        gateway <- AllInOneWiring
          .resource[IO](config, Telemetry.noop[IO], logger, urlPolicy = Some(UrlPolicy.Dev))
        binding <- KuiServer.resource[IO](
          ephemeral,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend)).use { case (binding, backend) =>
        val baseUrl = s"http://localhost:${binding.port}"
        for {
          exceedsMax <- basicRequest
            .get(
              Uri.unsafeParse(s"$baseUrl/api/v1/clusters/${unmeasuredCluster.id.value}/topics?pageSize=20")
            )
            .response(asStringAlways)
            .send(backend)
          omitted <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/clusters/${unmeasuredCluster.id.value}/topics"))
            .response(asStringAlways)
            .send(backend)
        } yield {
          assertEquals(exceedsMax.code.code, 400, exceedsMax.body)
          assert(exceedsMax.body.contains("KUI-VALIDATION"), exceedsMax.body)
          assert(exceedsMax.body.contains("pageSize"), exceedsMax.body)
          // Omitted pageSize must NOT be rejected (gateway did not stamp default 25 > maxPageSize 10).
          assertEquals(omitted.code.code, 200, omitted.body)
        }
      }
    }
  }

  test(
    "all-in-one dashboard GET /api/v1/clusters succeeds without pageSize validation error when maxPageSize < 500 and links spans"
  ) {
    val fastFailCluster = unmeasuredCluster.copy(
      bootstrapServers = BootstrapServers.unsafe("127.0.0.1:1"),
      admin = AdminTuning.default.copy(requestTimeout = 50.millis, apiTimeout = 100.millis)
    )
    val config = AllInOneConfig.Default.copy(
      server = ephemeral,
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      clusters = List(fastFailCluster),
      topics = TopicsConfig.Default.copy(
        defaultPageSize = kui.kernel.PageSize.unsafe(5),
        maxPageSize = kui.kernel.PageSize.unsafe(10)
      )
    )

    OtelJavaTestkit
      .inMemory[IO](_.addTextMapPropagators(W3CTraceContextPropagator.getInstance()))
      .use { testkit =>
        val telemetry = Telemetry.fromProviders[IO](testkit.tracerProvider, testkit.meterProvider)
        FakeStructuredLogger[IO].flatMap { logger =>
          (for {
            gateway <- AllInOneWiring
              .resource[IO](config, telemetry, logger, urlPolicy = Some(UrlPolicy.Dev))
            binding <- KuiServer.resource[IO](
              ephemeral,
              gateway.routes,
              gateway.interceptors,
              logger,
              gracefulShutdown = 10.millis
            )
            backend <- HttpClientFs2Backend.resource[IO]()
          } yield (binding, backend)).use { case (binding, backend) =>
            val baseUrl = s"http://localhost:${binding.port}"
            for {
              overview <- basicRequest
                .get(Uri.unsafeParse(s"$baseUrl/api/v1/clusters"))
                .response(asStringAlways)
                .send(backend)
              spans <- testkit.finishedSpans
            } yield {
              assertEquals(overview.code.code, 200, overview.body)
              val json = io.circe.parser
                .parse(overview.body)
                .fold(err => fail(s"invalid dashboard JSON: $err\n${overview.body}"), identity)
              val clusters = json.hcursor
                .downField("clusters")
                .downField("data")
                .as[List[io.circe.Json]]
                .fold(err => fail(s"missing clusters.data array: $err\n${overview.body}"), identity)
              val row = clusters
                .find(_.hcursor.downField("cluster").get[String]("id").contains(fastFailCluster.id.value))
                .getOrElse(fail(s"missing cluster ${fastFailCluster.id.value} in ${overview.body}"))
              val topicsSection = row.hcursor.downField("topics").focus.map(_.noSpaces).getOrElse("")
              assert(
                !topicsSection.contains("pageSize") && !topicsSection.contains("KUI-VALIDATION"),
                s"dashboard topics section must retry without pageSize when maxPageSize < 500, got: $topicsSection"
              )

              // Verify end-to-end distributed trace continuity across gateway -> in-process services.
              val gatewaySpan = spans
                .find(s => s.getName.contains("gateway") && s.getKind == OtelSpanKind.SERVER)
                .getOrElse(fail(s"missing gateway server span in ${spans.map(_.getName)}"))
              val clusterClientSpans = spans.filter(s =>
                s.getName == "GET cluster" && s.getKind == OtelSpanKind.CLIENT &&
                  s.getTraceId == gatewaySpan.getTraceId
              )
              assert(
                clusterClientSpans.nonEmpty,
                s"expected in-process GET cluster client span in gateway trace ${gatewaySpan.getTraceId}"
              )
              val clusterServerLinked = spans.exists(s =>
                s.getName.startsWith("kui.cluster.") && s.getKind == OtelSpanKind.SERVER &&
                  s.getTraceId == gatewaySpan.getTraceId &&
                  clusterClientSpans.exists(_.getSpanId == s.getParentSpanId)
              )
              assert(
                clusterServerLinked,
                s"expected downstream cluster server span parented under in-process client span in ${spans
                    .map(s => (s.getName, s.getTraceId, s.getSpanId, s.getParentSpanId))}"
              )
              val topicClientSpans = spans.filter(s =>
                s.getName == "GET topic" && s.getKind == OtelSpanKind.CLIENT &&
                  s.getTraceId == gatewaySpan.getTraceId
              )
              assert(
                topicClientSpans.size >= 2,
                s"expected initial pageSize=500 call and fallback retry to topic service, got ${topicClientSpans.size} client spans"
              )
            }
          }
        }
      }
  }

  test("warnAboutRiskyMaskingPatterns logs WARN entries without leaking raw masking patterns") {
    import kui.config.MaskingConfig
    import kui.security.masking.{MaskingKind, MaskingRule}

    val riskyCluster = unmeasuredCluster.copy(
      masking = MaskingConfig(
        List(MaskingRule.onFieldPattern(MaskingKind.Remove, "(sensitiveField+)+".r))
      )
    )
    val config = AllInOneConfig.Default.copy(clusters = List(riskyCluster))

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- AllInOneWiring.warnAboutRiskyMaskingPatterns[IO](logger, config)
      entries <- logger.entries
    } yield {
      assertEquals(entries.map(_.level), List("warn"))
      assert(
        entries.head.message.contains("cluster 'prod-eu' masking[0].fieldsNamePattern"),
        entries.head.message
      )
      assert(!entries.head.message.contains("sensitiveField"), entries.head.message)
    }
  }
}
