package kui.metrics.app

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.kernel.Resource
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import fs2.Stream
import io.circe.Json
import io.circe.parser.parse
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.metrics.{
  Meter as JMeter,
  MeterBuilder as JMeterBuilder,
  MeterProvider as JMeterProvider
}
import io.opentelemetry.api.trace.TracerProvider as JTracerProvider
import io.opentelemetry.context.propagation.ContextPropagators
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.OtelJava
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.cache.CacheMetrics
import kui.config.*
import kui.contracts.KuiEndpoint
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, PositiveInt, RoleName, Secret, UserName}
import kui.metrics.api.MetricsApi
import kui.metrics.application.{MetricsReading, MetricsUseCases}
import kui.metrics.contract.MetricsEndpoints
import kui.metrics.domain.{
  BrokerSample,
  LatencySeries,
  MetricsSourcePort,
  Observed,
  RecordSizeReading,
  RequestHandlerReading,
  ThroughputRange,
  ThroughputSeries,
  TopProducers
}
import kui.metrics.infrastructure.MetricsBuffer
import kui.metrics.infrastructure.prometheus.{
  CompiledPromQuery,
  InstantQueryResult,
  PrometheusProbe,
  PrometheusQueryClient,
  PrometheusQueryMetrics,
  QueryAnswer,
  RangeQueryResult
}
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The composition root, built and run, because nothing else can see what it decides.
  *
  * ==Why this suite exists==
  *
  * Wave 4's verification found six rules decided in `MetricsWiring` that no suite executed, for one reason:
  * **nothing constructed `MetricsWiring`**. The scrape cadence, the call-timeout budget, the bulkhead width,
  * the retry count, the bucket step and the sample ceiling were all read from configuration, passed into
  * something, and never observed. `BrokerScrapeLoopSuite`'s own header admitted it assembled the collector
  * "the way `MetricsWiring` assembles it" — by hand, in the test, which is the arrangement rather than the
  * product. Every case below goes through `MetricsWiring` itself.
  *
  * The suite was called `ThroughputScrapeLoopSuite` when that sentence was written, and its subject
  * `ThroughputScrapeLoop`; both were renamed when the scrape stopped being about throughput alone. Wave 6
  * corrected `MT-002`'s note in `docs/FEATURE_MATRIX.md:589-591` for exactly this and missed the copy here,
  * which is the third time a renamed class has survived in prose that nothing compiles.
  *
  * ==Two seams, and why each is used where it is==
  *
  * `makeWith` is `make`'s body with the address rule handed in, so that both halves of that rule can be
  * exercised on one machine: `UrlPolicy.Dev` admits the loopback exporter this suite starts, and
  * `UrlPolicy.Strict` — which is what `make` reads from an environment with no `KUI_ALLOW_PRIVATE_UPSTREAMS`
  * in it — refuses it by name. `collectors` hands back the buffers it built, so the three numbers that are
  * only observable through `record` can be asserted without waiting on a clock.
  *
  * ==A real socket, deliberately==
  *
  * The exporter here is a JDK `HttpServer` on a loopback port, not a stub backend. A stub cannot be late, and
  * "late" is the whole of what `callTimeout` is about; it also cannot be counted, and a cadence is a count
  * over a window. Everything below it — the pool, the breaker, the bulkhead, the timeout — is the production
  * `UpstreamClient`.
  */
final class MetricsWiringSuite extends KuiIOSuite {

  private val quickstart = ClusterId.unsafe("quickstart")
  private val unmeasured = ClusterId.unsafe("legacy")

  /** A body carrying every family this build reads, so that a landed scrape is visible on any card. */
  private def exposition(bytesIn: Double): String =
    s"""kafka_server_brokertopicmetrics_bytesinpersec_oneminuterate $bytesIn
       |kafka_server_brokertopicmetrics_bytesoutpersec_oneminuterate ${bytesIn * 2}
       |kafka_server_brokertopicmetrics_messagesinpersec_oneminuterate ${bytesIn / 100}
       |""".stripMargin

  // -----------------------------------------------------------------------------------------------
  // A real exporter on a loopback port
  // -----------------------------------------------------------------------------------------------

  /** What the fake exporter did while a case was running. */
  final private class Exporter(val port: Int, val requests: AtomicInteger) {
    def url: SafeUrl = SafeUrl.unsafe(s"http://127.0.0.1:$port/metrics")
    def hits: IO[Int] = IO(requests.get())
  }

  /** An exposition endpoint that answers after `delay`, counting what it was asked.
    *
    * `delay` waits on a `CountDownLatch` released at resource finalization rather than `Thread.sleep`, so
    * stopping the server unblocks any in-flight slow handler immediately.
    */
  private def exporter(body: Double => String, delay: FiniteDuration = 0.millis): Resource[IO, Exporter] =
    Resource
      .make(
        IO.blocking {
          val counter = new AtomicInteger(0)
          val closed = new CountDownLatch(1)
          val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          val executor = Executors.newCachedThreadPool()
          server.setExecutor(executor)
          server.createContext(
            "/",
            (exchange: HttpExchange) => {
              val served = counter.incrementAndGet()
              try {
                val stopped =
                  if delay.toMillis > 0L then closed.await(delay.toMillis, TimeUnit.MILLISECONDS)
                  else false
                if !stopped then {
                  val bytes = body(served.toDouble).getBytes(StandardCharsets.UTF_8)
                  exchange.getResponseHeaders.add("Content-Type", "text/plain; version=0.0.4")
                  exchange.sendResponseHeaders(200, bytes.length.toLong)
                  exchange.getResponseBody.write(bytes)
                }
              } finally exchange.close()
            }
          )
          server.start()
          (server, executor, closed, new Exporter(server.getAddress.getPort, counter))
        }
      )((server, executor, closed, _) =>
        IO.blocking {
          closed.countDown()
          server.stop(0)
          val _ = executor.shutdownNow()
        }
      )
      .map((_, _, _, handle) => handle)

  // -----------------------------------------------------------------------------------------------
  // The configuration the wiring is built from
  // -----------------------------------------------------------------------------------------------

  private def cluster(id: ClusterId): ClusterConfig =
    ClusterConfig(
      id = id,
      name = id.value.capitalize,
      bootstrapServers = BootstrapServers.unsafe("localhost:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default
    )

  /** The `kui.metrics` section, as a value rather than as text.
    *
    * The intervals here are shorter than `MetricsConfig.MinScrapeInterval`, and that is the point: the
    * loader's bounds keep an *operator* from configuring a cadence that would hammer an exporter, while what
    * is under test is whether the wiring uses the number it was given at all. A five-second floor would make
    * every cadence case a five-second case.
    */
  private def metricsConfig(
      url: SafeUrl,
      interval: FiniteDuration = 100.millis,
      callTimeout: FiniteDuration = 2.seconds,
      retention: FiniteDuration = 24.hours,
      maxSamples: Int = 5000,
      maxResponseBytes: Int = MetricsSourceSettings.DefaultMaxResponseBytes,
      kind: MetricsSourceKind = MetricsSourceKind.Prometheus
  ): MetricsConfig =
    MetricsConfig(
      scrapeInterval = interval,
      retention = retention,
      maxSamplesPerSeries = maxSamples,
      sources = Map(
        quickstart -> MetricsSourceSettings(
          url,
          kind,
          callTimeout,
          maxResponseBytes = maxResponseBytes
        )
      )
    )

  private def querySettings(
      url: SafeUrl,
      auth: UpstreamAuthConfig = UpstreamAuthConfig.Anonymous
  ): MetricsSourceSettings =
    MetricsSourceSettings(
      url = url,
      kind = MetricsSourceKind.PrometheusApi,
      callTimeout = 2.seconds,
      queryTimeout = 1.second,
      maxConcurrentQueries = 3,
      auth = auth
    )

  /** Thirty-two bytes, which is the shortest key HS256 accepts. */
  private val key: SigningKey =
    SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))

  private val codec: PrincipalCodec[IO] =
    JwsPrincipalCodec
      .make[IO](NonEmptyList.of(key), "kui-gateway")
      .getOrElse(throw new IllegalStateException("the test signing key is too short for HS256"))

  private def wiring(
      metrics: MetricsConfig,
      policy: UrlPolicy,
      logger: FakeStructuredLogger[IO],
      clusters: List[ClusterConfig] = List(cluster(quickstart), cluster(unmeasured))
  ): Resource[IO, MetricsServer[IO]] =
    MetricsWiring.makeWith[IO](clusters, metrics, policy, Telemetry.noop[IO], codec, logger)

  test("the wired capability source follows runtime add, profile change and removal events") {
    for {
      added <- Deferred[IO, Unit]
      change <- Deferred[IO, Unit]
      changed <- Deferred[IO, Unit]
      remove <- Deferred[IO, Unit]
      removed <- Deferred[IO, Unit]
      logger <- FakeStructuredLogger[IO]
      initial = cluster(quickstart)
      changes = Stream.emit(List(initial)) ++ Stream.exec(added.complete(()).void *> change.get) ++
        Stream.emit(List(initial.copy(name = "renamed"))) ++
        Stream.exec(changed.complete(()).void *> remove.get) ++ Stream.emit(Nil) ++
        Stream.exec(removed.complete(()).void) ++ Stream.never[IO]
      _ <- MetricsWiring
        .makeWith[IO](
          Nil,
          MetricsConfig.Default,
          UrlPolicy.Dev,
          Telemetry.noop[IO],
          codec,
          logger,
          Some(changes)
        )
        .use { service =>
          for {
            _ <- added.get
            first <- service.capabilities
            _ = assertEquals(first.clusters.keySet, Set(quickstart))
            _ <- change.complete(())
            _ <- changed.get
            next <- service.capabilities
            _ = assertEquals(next.clusters(quickstart).name, Some("renamed"))
            _ <- remove.complete(())
            _ <- removed.get
            last <- service.capabilities
            _ = assertEquals(last.clusters.size, 0)
          } yield ()
        }
    } yield ()
  }

  // -----------------------------------------------------------------------------------------------
  // Asking the wiring's own routes, which is what a browser reaches
  // -----------------------------------------------------------------------------------------------

  private def backendFor(server: MetricsServer[IO]): Backend[IO] =
    TapirStubInterpreter(server.interceptors, BackendStub[IO](summon))
      .whenServerEndpointsRunLogic(server.routes)
      .backend()

  private def throughputOf(server: MetricsServer[IO], of: ClusterId): IO[Json] = {
    val path = s"/internal/v1/clusters/${of.value}/metrics/throughput"

    IO.realTimeInstant
      .flatMap(now =>
        codec.sign(
          PrincipalClaims(
            subject = UserName.unsafe("alice"),
            roles = Set.empty,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = MetricsApi.Id,
            requestDigest = RequestDigest.ofRequestLine("GET", path)
          )
        )
      )
      .flatMap(signed =>
        basicRequest
          .get(Uri.unsafeParse(s"http://metrics$path"))
          .header(KuiEndpoint.PrincipalHeader, signed.value)
          .response(asStringAlways)
          .send(backendFor(server))
      )
      .map(response => parse(response.body).fold(failure => fail(s"not JSON: ${failure.message}"), identity))
  }

  private def measuredRates(document: Json): List[Double] =
    document.hcursor
      .downField("throughput")
      .downField("data")
      .downField("buckets")
      .as[List[Json]]
      .getOrElse(Nil)
      .flatMap(_.hcursor.get[Option[Double]]("bytesInPerSecond").toOption.flatten)

  private def sectionStatus(document: Json): String =
    document.hcursor.downField("throughput").get[String]("status").getOrElse("<no status>")

  // -----------------------------------------------------------------------------------------------
  // The capability, and the refusal beside it
  // -----------------------------------------------------------------------------------------------

  test("a wiring built by MetricsWiring.make measures a configured cluster end to end") {
    // Configuration in, HTTP out, a bucket on the wire. Every layer between is the production one: the
    // profile list, the connection pool, the breaker, the scrape loop, the buffer, the use case, the
    // mapping and the route. Nothing below is worth reading if this case is not green.
    for {
      log <- FakeStructuredLogger[IO]
      rates <- exporter(_ => exposition(124800.5)).use { serving =>
        wiring(metricsConfig(serving.url), UrlPolicy.Dev, log).use { server =>
          // Polled rather than read once after a fixed sleep: on a loaded CI runner the first bucket can
          // land after any fixed wait, and an early read then reports an empty list for a working wiring.
          untilNonEmpty(throughputOf(server, quickstart).map(measuredRates), within = 10.seconds)
        }
      }
    } yield assertEquals(rates.distinct, List(124800.5), s"expected the served rate on the wire, got $rates")
  }

  /** Reads until the list is non-empty or `within` has passed, and returns the last read either way, so a
    * miss still fails on the assertion that names what was expected rather than on a bare timeout.
    */
  private def untilNonEmpty[A](read: IO[List[A]], within: FiniteDuration): IO[List[A]] =
    IO.monotonic.flatMap { start =>
      def loop: IO[List[A]] =
        read.flatMap(values =>
          IO.monotonic.flatMap(now =>
            if values.nonEmpty || now - start >= within then IO.pure(values)
            else IO.sleep(50.millis) *> loop
          )
        )
      loop
    }

  private def until[A](read: IO[A], predicate: A => Boolean, within: FiniteDuration): IO[A] =
    IO.monotonic.flatMap { start =>
      def loop: IO[A] =
        read.flatMap(value =>
          IO.monotonic.flatMap(now =>
            if predicate(value) || now - start >= within then IO.pure(value)
            else IO.sleep(25.millis) *> loop
          )
        )
      loop
    }

  test("the collector applies the configured response byte ceiling") {
    val limit = MetricsSourceSettings.MinResponseBytes
    val oversized = exposition(1.0) + "#" + ("x" * limit)

    for {
      log <- FakeStructuredLogger[IO]
      observed <- exporter(_ => oversized).use { serving =>
        wiring(
          metricsConfig(serving.url, maxResponseBytes = limit),
          UrlPolicy.Dev,
          log
        ).use { server =>
          for {
            hits <- until(serving.hits, (n: Int) => n > 0, within = 10.seconds)
            _ <- untilNonEmpty(log.entries.map(_.filter(_.level == "warn")), within = 10.seconds)
            document <- throughputOf(server, quickstart)
          } yield (document, hits)
        }
      }
    } yield {
      val (document, hits) = observed
      assert(hits > 0, s"expected the exporter to be scraped, got $hits requests")
      assertEquals(measuredRates(document), Nil)
    }
  }

  test("a wiring built by MetricsWiring.make scrapes at the configured interval") {
    // Synchronize on two distinct scrape arrivals rather than counting hits inside a fixed wall-clock window
    // (multi-tick cadence arithmetic is covered deterministically by `BrokerScrapeLoopSuite` under
    // `TestControl`). A wiring that ignored `scrapeInterval` and fell back to the 30s default would never
    // produce a second hit within this wait.
    for {
      log <- FakeStructuredLogger[IO]
      hits <- exporter(served => exposition(served * 100.0)).use { serving =>
        wiring(metricsConfig(serving.url, interval = 100.millis), UrlPolicy.Dev, log).use(_ =>
          until(serving.hits, (n: Int) => n >= 2, within = 5.seconds)
        )
      }
    } yield assert(hits >= 2, s"expected at least 2 scrapes at 100ms interval; the exporter saw $hits")
  }

  test("a wiring built by MetricsWiring.make bounds a scrape by the configured callTimeout") {
    // **A rule this packet owns.** `kui.metrics.sources.<id>.callTimeout` is the whole-call budget, and it
    // is the only thing standing between one slow exporter and a scrape fibre that never comes back. The
    // exporter here answers in 900 ms and the budget is 150 ms, so every pass must be cut short: the
    // failure is logged as a timeout and no sample reaches the buffer.
    for {
      log <- FakeStructuredLogger[IO]
      observed <- exporter(_ => exposition(500.0), delay = 900.millis).use { serving =>
        wiring(
          metricsConfig(serving.url, interval = 200.millis, callTimeout = 150.millis),
          UrlPolicy.Dev,
          log
        ).use { server =>
          for {
            timeouts <- untilNonEmpty(
              log.entries.map(_.filter(_.context.get("error.code").contains("KUI-TIMEOUT"))),
              within = 10.seconds
            )
            rates <- throughputOf(server, quickstart).map(measuredRates)
          } yield (rates, timeouts)
        }
      }
      entries <- log.entries
    } yield {
      val (rates, timeouts) = observed
      assertEquals(rates, Nil, s"a scrape outside its budget must file nothing; got $rates")
      assert(
        timeouts.nonEmpty,
        s"the budget must be enforced and said out loud; entries were ${entries.map(_.context)}"
      )
    }
  }

  test("the same wiring under the strict address rule refuses the loopback exporter by name") {
    // The other half of `UrlPolicy`, on the same exporter as the case above. `make` reads
    // `KUI_ALLOW_PRIVATE_UPSTREAMS` from the environment and gets `Strict` without it, so this is what a
    // production process does with a private address: it starts, it serves, it measures nothing, and it
    // says why. ARCHITECTURE.md §14 is the rule; a card that quietly stayed empty would be the bug.
    for {
      log <- FakeStructuredLogger[IO]
      observed <- exporter(_ => exposition(1.0)).use { serving =>
        // Verify directly that `UrlPolicy.Strict` rejects this loopback address before wiring runs.
        val policyCheck = SafeUrl.from(serving.url.value, UrlPolicy.Strict)
        wiring(metricsConfig(serving.url), UrlPolicy.Strict, log).use { server =>
          for {
            refusals <- untilNonEmpty(
              log.entries.map(
                _.filter(entry =>
                  entry.level == "warn" && entry.message.toLowerCase.contains("could not be read")
                )
              ),
              within = 10.seconds
            )
            document <- throughputOf(server, quickstart)
            hits <- serving.hits
          } yield (document, hits, refusals, policyCheck)
        }
      }
      entries <- log.entries
    } yield {
      val (document, hits, refusals, policyCheck) = observed
      assert(
        policyCheck.left.exists(_.message.toLowerCase.contains("loopback")),
        s"expected strict URL policy to reject loopback address; got $policyCheck"
      )
      assertEquals(measuredRates(document), Nil)
      // Still `ok` with a full axis of gaps, not a 500: the endpoint answers, and the operator's evidence
      // is the log line naming the refused upstream rather than a red panel naming nothing.
      assertEquals(sectionStatus(document), "ok")
      assert(
        refusals.exists(entry =>
          entry.level == "warn" &&
            entry.context.get("cluster").contains(quickstart.value) &&
            entry.context.get("error.code").contains("KUI-UPSTREAM-UNAVAILABLE") &&
            entry.message.contains(s"metrics-exporter-${quickstart.value} could not be reached")
        ),
        s"a refused address must be reported with upstream name and error code; entries were " +
          s"${entries.map(e => (e.level, e.context, e.message))}"
      )
      assertEquals(hits, 0, s"strict URL policy must never dial the loopback exporter; got $hits hits")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // The four numbers the wiring hands to the collector
  // -----------------------------------------------------------------------------------------------

  /** The buffers `make` builds, for the numbers that are only visible through `record`.
    *
    * The address is a port nothing is listening on, so the scrape loop runs and files nothing: what the cases
    * below assert is the shape of the window the wiring built, not the timing of a scrape.
    */
  private def buffersFor(metrics: MetricsConfig): Resource[IO, Map[ClusterId, MetricsBuffer[IO]]] =
    Resource.eval(FakeStructuredLogger[IO]).flatMap { log =>
      Resource
        .eval(MeterProvider.noop[IO].get("kui.metrics"))
        .flatMap(meter =>
          MetricsWiring.collectors[IO](
            List(cluster(quickstart), cluster(unmeasured)),
            metrics,
            UrlPolicy.Dev,
            Telemetry.noop[IO],
            meter,
            log
          )
        )
    }

  private def bufferOf(metrics: MetricsConfig)(assertion: MetricsBuffer[IO] => IO[Unit]): IO[Unit] =
    buffersFor(metrics).use(buffers =>
      assertion(buffers.getOrElse(quickstart, fail("the configured cluster got no collector")))
    )

  test("the buffer files samples under the configured scrape interval, not some multiple of it") {
    // The bucket step is `kui.metrics.scrapeInterval`, so two scrapes one interval apart are two readings
    // and the range bucket that holds both draws their mean. Widen the step and they collapse into one
    // bucket where the later one replaces the earlier, and the chart quietly draws the last sample of
    // each group as though it were the period's rate.
    val at = Instant.parse("2026-09-06T12:00:00Z")
    val unreachable = SafeUrl.unsafe("http://127.0.0.1:1/metrics")

    bufferOf(metricsConfig(unreachable, interval = 1.minute)) { buffer =>
      def sample(seconds: Long, rate: Double): BrokerSample =
        BrokerSample.empty(at.minusSeconds(seconds)).copy(bytesInPerSecond = Some(rate))

      buffer.record(sample(120L, 100.0)) *>
        buffer.record(sample(60L, 300.0)) *>
        buffer.throughput(ThroughputRange.Last24Hours, at).map {
          case Right(series) =>
            // Two samples, two one-minute buckets, one five-minute range bucket: mean 200. A step of
            // twelve minutes would keep only the later one and answer 300.
            assertEquals(series.buckets.flatMap(_.bytesInPerSecond), List(200.0))
          case Left(failure) => fail(s"throughput never refuses a read; got $failure")
        }
    }
  }

  test("the buffer keeps at most the configured maxSamplesPerSeries") {
    // The ceiling that holds when the cadence and the retention multiply out to more resident memory than
    // the operator who typed them asked for. Raise it and the oldest reading survives, which is the same
    // chart drawn from more memory than was asked for — visible here as a mean rather than as a heap.
    val at = Instant.parse("2026-09-06T12:00:00Z")
    val unreachable = SafeUrl.unsafe("http://127.0.0.1:1/metrics")

    bufferOf(metricsConfig(unreachable, interval = 1.minute, maxSamples = 2)) { buffer =>
      def sample(seconds: Long, rate: Double): BrokerSample =
        BrokerSample.empty(at.minusSeconds(seconds)).copy(bytesInPerSecond = Some(rate))

      buffer.record(sample(180L, 900.0)) *>
        buffer.record(sample(120L, 100.0)) *>
        buffer.record(sample(60L, 300.0)) *>
        buffer.throughput(ThroughputRange.Last24Hours, at).map {
          case Right(series) =>
            // Three readings, a ceiling of two: the oldest is gone and the bucket is the mean of the two
            // that survived. A larger ceiling answers the mean of all three, which is 433.3…
            assertEquals(series.buckets.flatMap(_.bytesInPerSecond), List(200.0))
          case Left(failure) => fail(s"throughput never refuses a read; got $failure")
        }
    }
  }

  test("a cluster with no readable source gets no collector, and no pool is built for it") {
    // A deployment that measures nothing builds no connection pool, no breaker and no fibre — the same
    // argument the schema service makes for a cluster with no registry. An idle upstream publishes a
    // permanently zero series on every dashboard that charts it.
    val jmx = metricsConfig(SafeUrl.unsafe("http://127.0.0.1:1/metrics"), kind = MetricsSourceKind.Jmx)

    for {
      declared <- buffersFor(jmx).use(buffers => IO.pure(buffers.keySet))
      none <- buffersFor(MetricsConfig.Default).use(buffers => IO.pure(buffers.keySet))
    } yield {
      assertEquals(declared, Set.empty[ClusterId], "a source this build cannot read gets no collector")
      assertEquals(none, Set.empty[ClusterId], "a deployment with no sources gets no collector")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Prometheus query clients: source ownership without a scrape loop
  // -----------------------------------------------------------------------------------------------

  test("no API source invokes the query-client builder") {
    for {
      builds <- Ref.of[IO, Int](0)
      clients <- MetricsWiring
        .queryClientsFrom[IO](List(cluster(quickstart)), MetricsConfig.Default) { (_, _) =>
          Resource.eval(builds.update(_ + 1).as(new InertQueryClient))
        }
        .use(IO.pure)
      count <- builds.get
    } yield {
      assertEquals(clients, Map.empty[ClusterId, PrometheusQueryClient[IO]])
      assertEquals(count, 0, "the empty selector must return before allocating a transport or pool")
    }
  }

  test("query-client resources are isolated per API source and all are finalized") {
    val queryA = ClusterId.unsafe("query-a")
    val queryB = ClusterId.unsafe("query-b")
    val scrape = ClusterId.unsafe("scrape")
    val settings = querySettings(SafeUrl.unsafe("http://prometheus:9090"))
    val metrics = MetricsConfig.Default.copy(sources =
      Map(
        queryA -> settings,
        queryB -> settings.copy(url = SafeUrl.unsafe("http://prometheus-b:9090")),
        scrape -> settings.copy(
          url = SafeUrl.unsafe("http://exporter:9404/metrics"),
          kind = MetricsSourceKind.Prometheus
        )
      )
    )

    for {
      acquired <- Ref.of[IO, List[ClusterId]](Nil)
      released <- Ref.of[IO, List[ClusterId]](Nil)
      inside <- MetricsWiring
        .queryClientsFrom[IO](List(cluster(queryA), cluster(scrape), cluster(queryB)), metrics) { (id, _) =>
          Resource.make(acquired.update(id :: _).as(new InertQueryClient))(_ => released.update(id :: _))
        }
        .use(clients => released.get.map(before => clients.keySet -> before))
      after <- released.get
      built <- acquired.get
    } yield {
      assertEquals(inside._1, Set(queryA, queryB))
      assertEquals(inside._2, Nil, "clients must remain live until the owning wiring is released")
      assertEquals(built.toSet, Set(queryA, queryB))
      assertEquals(after.toSet, Set(queryA, queryB))
    }
  }

  test("an API source performs no remote request until its client is used") {
    val body =
      """{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,"1"]}]}}"""

    for {
      log <- FakeStructuredLogger[IO]
      result <- exporter(_ => body).use { serving =>
        val metrics = MetricsConfig.Default.copy(sources = Map(quickstart -> querySettings(serving.url)))
        Resource
          .eval(MeterProvider.noop[IO].get("kui.metrics"))
          .flatMap(meter =>
            MetricsWiring.queryClients[IO](
              List(cluster(quickstart)),
              metrics,
              UrlPolicy.Dev,
              Telemetry.noop[IO],
              meter,
              log
            )
          )
          .use { clients =>
            for {
              before <- serving.hits
              probe <- clients(quickstart).probe(Instant.parse("2026-09-20T12:00:00Z"))
              after <- serving.hits
            } yield (before, probe, after)
          }
      }
    } yield {
      assertEquals(result._1, 0, "resource acquisition must not probe Prometheus")
      assert(result._2.isRight, result._2.toString)
      assertEquals(result._3, 1)
    }
  }

  test("an unreachable API source does not fail startup or add a readiness check") {
    val metrics = MetricsConfig.Default.copy(sources =
      Map(
        quickstart -> querySettings(SafeUrl.unsafe("http://127.0.0.1:1/prometheus"))
      )
    )

    for {
      log <- FakeStructuredLogger[IO]
      readiness <- wiring(metrics, UrlPolicy.Dev, log).use(server => IO.pure(server.readiness))
    } yield assertEquals(readiness, Nil)
  }

  test("a cluster the wiring built no collector for answers not_configured through the real routes") {
    for {
      log <- FakeStructuredLogger[IO]
      document <- exporter(_ => exposition(1.0)).use(serving =>
        wiring(metricsConfig(serving.url), UrlPolicy.Dev, log).use(server => throughputOf(server, unmeasured))
      )
    } yield assertEquals(sectionStatus(document), "not_configured")
  }

  // -----------------------------------------------------------------------------------------------
  // The resilience an exporter is called behind
  // -----------------------------------------------------------------------------------------------

  test("the exporter is called with one address, one call at a time, no retry, and the operator's budget") {
    // **A rule this packet owns**, and the one number in it that has no behavioural gate: `maxRetries`.
    // A retry only fires on a connection-level failure, which the breaker already counts once for the
    // whole call, and the backoff is full jitter — so the difference between zero retries and five is not
    // observable in a count or in a duration without making the case a coin toss. Asserted at the
    // decision point instead, which is the value the wiring hands `UpstreamClient` and the only place any
    // of these four is chosen.
    val settings =
      MetricsSourceSettings(SafeUrl.unsafe("http://kafka-metrics:5556/metrics"), callTimeout = 7.seconds)
    val config = MetricsWiring.upstreamConfig(quickstart, settings, UrlPolicy.Dev)

    assertEquals(config.maxRetries, 0, "a scrape is a poll: the next one is already scheduled")
    assertEquals(config.maxConcurrent, PositiveInt.unsafe(1), "there is one caller, asking once per interval")
    assertEquals(config.urls, NonEmptyList.one(settings.url), "kui.metrics.sources.<id>.url is one address")
    assertEquals(config.callTimeout, 7.seconds, "the whole-call budget is the operator's, unmodified")
    assertEquals(config.urlPolicy, UrlPolicy.Dev)
    // A name and never an address: a connection failure's text routinely carries hosts and ports, and
    // ADR-034 keeps them out of a user-visible message.
    assertEquals(config.name, "metrics-exporter-quickstart")
  }

  test("the query API uses one address, its configured bulkhead and whole-call budget, with zero retry") {
    val settings = querySettings(SafeUrl.unsafe("https://prometheus.example/prometheus")).copy(
      callTimeout = 17.seconds,
      maxConcurrentQueries = 7
    )
    val config = MetricsWiring.queryUpstreamConfig(quickstart, settings, UrlPolicy.Strict)

    assertEquals(config.maxRetries, 0)
    assertEquals(config.maxConcurrent, PositiveInt.unsafe(7))
    assertEquals(config.urls, NonEmptyList.one(settings.url))
    assertEquals(config.callTimeout, 17.seconds)
    assertEquals(config.urlPolicy, UrlPolicy.Strict)
    assertEquals(config.name, "prometheus-query-quickstart")
  }

  test("non-positive maxConcurrentQueries clamps to PositiveInt.One across pool and bulkhead configs") {
    List(0, -1, -100).foreach { raw =>
      val settings = querySettings(SafeUrl.unsafe("https://prometheus.example/prometheus")).copy(
        maxConcurrentQueries = raw
      )
      val capacity = MetricsWiring.queryTransportCapacity(settings)
      val upstream = MetricsWiring.queryUpstreamConfig(quickstart, settings, UrlPolicy.Strict)

      assertEquals(capacity, (1, 2), s"raw=$raw")
      assertEquals(upstream.maxConcurrent, PositiveInt.One, s"raw=$raw")
      assertEquals(capacity._1, upstream.maxConcurrent.value, s"raw=$raw")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // What the process says about itself
  // -----------------------------------------------------------------------------------------------

  test("the start-up log names the clusters this process will scrape") {
    // "Why is the throughput card showing a sentence?" is unanswerable after the fact unless the process
    // said so when it started. INFO for the clusters it will measure, WARN for a source it cannot read —
    // ADR-005's "say which keys are ignored" rule.
    for {
      log <- FakeStructuredLogger[IO]
      _ <- exporter(_ => exposition(1.0)).use(serving =>
        wiring(metricsConfig(serving.url), UrlPolicy.Dev, log).use(_ => IO.unit)
      )
      declared <- log.entriesWith("metrics.declaredSources")
    } yield {
      assertEquals(declared.map(_.context("metrics.declaredSources")), List("quickstart"))
      assertEquals(declared.map(_.level), List("info"))
    }
  }

  test("a source this build cannot read is a warning naming the cluster, not silence") {
    for {
      log <- FakeStructuredLogger[IO]
      _ <- wiring(
        metricsConfig(SafeUrl.unsafe("http://127.0.0.1:1/metrics"), kind = MetricsSourceKind.Jmx),
        UrlPolicy.Dev,
        log
      ).use(_ => IO.unit)
      unreadable <- log.entriesWith("metrics.unreadableSource")
    } yield {
      assertEquals(unreadable.map(_.level), List("warn"))
      assert(unreadable.exists(_.message.contains("kind: jmx")), unreadable.map(_.message).toString)
    }
  }

  test("an API source is logged as an internal query provider without leaking its URL or credentials") {
    val urlCanary = "prometheus-private-canary.example"
    val tokenCanary = "bearer-secret-canary"
    val metrics = MetricsConfig.Default.copy(sources =
      Map(
        quickstart -> querySettings(
          SafeUrl.unsafe(s"https://$urlCanary/prometheus"),
          UpstreamAuthConfig.Bearer(Secret(tokenCanary))
        )
      )
    )

    for {
      log <- FakeStructuredLogger[IO]
      _ <- wiring(metrics, UrlPolicy.Strict, log).use(server => IO(assertEquals(server.readiness, Nil)))
      querySources <- log.entriesWith("metrics.querySources")
      unreadable <- log.entriesWith("metrics.unreadableSource")
      entries <- log.entries
    } yield {
      assertEquals(querySources.map(_.context("metrics.querySources")), List("quickstart"))
      assertEquals(querySources.map(_.level), List("info"))
      assertEquals(unreadable, Nil, "a supported internal provider must not be logged as an unsupported kind")
      val rendered = entries.toString
      assert(!rendered.contains(urlCanary), rendered)
      assert(!rendered.contains(tokenCanary), rendered)
    }
  }

  test("nothing is scraped for a cluster whose configuration names no source") {
    // The collector list is derived from the configuration and not from the cluster list, so a two-cluster
    // deployment with one source builds one fibre. `CacheMetrics.noop` is not used here on purpose: the
    // buffers are the wiring's own.
    val _ = CacheMetrics.noop[IO]

    buffersFor(metricsConfig(SafeUrl.unsafe("http://127.0.0.1:1/metrics"))).use(buffers =>
      IO(assertEquals(buffers.keySet, Set(quickstart)))
    )
  }

  test("MetricsWiring enforces config.rbac with 403 KUI-FORBIDDEN across all five endpoints") {
    val viewer = RoleName.unsafe("metrics-viewer")
    val policy = RbacPolicy(
      roles = List(
        Role(
          name = viewer,
          clusters = Set(quickstart),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(kui.security.rbac.Resource.Metrics, None, Set(Action.MetricsView))
          )
        )
      ),
      defaultRole = None
    )
    val paths = MetricsEndpoints.all
      .map(_.showPathTemplate().takeWhile(_ != '?').replace("{clusterId}", quickstart.value))

    def request(backend: Backend[IO], path: String, roles: Set[RoleName]): IO[Response[String]] =
      IO.realTimeInstant
        .flatMap(now =>
          codec.sign(
            PrincipalClaims(
              subject = UserName.unsafe("alice"),
              roles = roles,
              kind = PrincipalKind.Session,
              sessionRef = None,
              issuedAt = now,
              expiresAt = now.plusSeconds(60L),
              audience = MetricsApi.Id,
              requestDigest = RequestDigest.ofRequestLine("GET", path)
            )
          )
        )
        .flatMap(signed =>
          basicRequest
            .get(Uri.unsafeParse(s"http://metrics$path"))
            .header(KuiEndpoint.PrincipalHeader, signed.value)
            .response(asStringAlways)
            .send(backend)
        )

    FakeStructuredLogger[IO].flatMap { logger =>
      MetricsWiring
        .makeWith[IO](
          List(cluster(quickstart)),
          MetricsConfig.Default,
          UrlPolicy.Dev,
          Telemetry.noop[IO],
          codec,
          logger,
          rbac = policy
        )
        .use { service =>
          val backend = backendFor(service)
          paths.traverse_ { path =>
            for {
              denied <- request(backend, path, Set.empty)
              allowed <- request(backend, path, Set(viewer))
            } yield {
              assertEquals(denied.code.code, 403, s"$path: ${denied.body}")
              assertEquals(
                parse(denied.body).flatMap(_.hcursor.get[String]("code")),
                Right("KUI-FORBIDDEN")
              )
              assertEquals(allowed.code.code, 200, s"$path: ${allowed.body}")
            }
          }
        }
    }
  }

  test("MetricsWiring allocates shared OTel instruments once across multiple clusters and reconciles") {
    val alpha = ClusterId.unsafe("alpha")
    val beta = ClusterId.unsafe("beta")
    val gamma = ClusterId.unsafe("gamma")
    val metrics = MetricsConfig.Default.copy(
      sources = Map(
        alpha -> MetricsSourceSettings(
          SafeUrl.unsafe("http://127.0.0.1:1/metrics"),
          MetricsSourceKind.Prometheus,
          callTimeout = 1.second
        ),
        beta -> querySettings(SafeUrl.unsafe("http://127.0.0.1:1/prometheus")),
        gamma -> querySettings(SafeUrl.unsafe("http://127.0.0.1:1/prometheus-2"))
      )
    )

    for {
      reconciled <- Deferred[IO, Unit]
      instruments = new ConcurrentLinkedQueue[String]()
      noop = OpenTelemetry.noop()
      recordingMeter = new RecordingJavaMeter(noop.getMeter(MetricsWiring.Instrumentation), instruments)
      jOtel = new OpenTelemetry {
        def getTracerProvider: JTracerProvider = noop.getTracerProvider
        def getPropagators: ContextPropagators = noop.getPropagators
        override def getMeterProvider: JMeterProvider = new JMeterProvider {
          def meterBuilder(instrumentationScopeName: String): JMeterBuilder =
            if instrumentationScopeName == MetricsWiring.Instrumentation then
              new JMeterBuilder {
                def setSchemaUrl(schemaUrl: String): JMeterBuilder = this
                def setInstrumentationVersion(instrumentationScopeVersion: String): JMeterBuilder = this
                def build(): JMeter = recordingMeter
              }
            else noop.getMeterProvider.meterBuilder(instrumentationScopeName)
        }
      }
      otel <- OtelJava.fromJOpenTelemetry[IO](jOtel)
      telemetry = Telemetry.fromProviders(otel.tracerProvider, otel.meterProvider)
      logger <- FakeStructuredLogger[IO]
      initial = List(cluster(alpha), cluster(beta), cluster(gamma))
      changes = Stream.emit(
        List(cluster(alpha).copy(name = "Alpha 2"), cluster(beta).copy(name = "Beta 2"), cluster(gamma))
      ) ++
        Stream.exec(reconciled.complete(()).void) ++ Stream.never[IO]
      _ <- MetricsWiring
        .makeWith[IO](
          initial,
          metrics,
          UrlPolicy.Dev,
          telemetry,
          codec,
          logger,
          Some(changes)
        )
        .use(_ => reconciled.get)
    } yield {
      val created = instruments.asScala.toList
      assert(created.nonEmpty, "expected metrics instruments to be registered")
      val duplicates = created.groupBy(identity).filter(_._2.size > 1)
      assertEquals(
        duplicates,
        Map.empty[String, List[String]],
        s"instruments registered per cluster/reconcile: $created"
      )
    }
  }

  test("metadata-only profile updates preserve MetricsBuffer history while updating capabilities") {
    val firstRate = 424200.0
    val serveFirst = new AtomicInteger(1)
    for {
      log <- FakeStructuredLogger[IO]
      applyRename <- Deferred[IO, Unit]
      renamed <- Deferred[IO, Unit]
      result <- exporter(
        body = _ =>
          if serveFirst.getAndSet(0) == 1 then exposition(firstRate)
          else "# no metrics on subsequent scrapes\n"
      ).use { serving =>
        val initial = cluster(quickstart)
        val changes =
          Stream.exec(applyRename.get) ++
            Stream.emit(List(initial.copy(name = "Quickstart Renamed", readOnly = true))) ++
            Stream.exec(renamed.complete(()).void) ++
            Stream.never[IO]
        MetricsWiring
          .makeWith[IO](
            List(initial),
            metricsConfig(serving.url, interval = 100.millis),
            UrlPolicy.Dev,
            Telemetry.noop[IO],
            codec,
            log,
            Some(changes)
          )
          .use { server =>
            for {
              before <- untilNonEmpty(
                throughputOf(server, quickstart).map(measuredRates),
                within = 10.seconds
              )
              _ <- applyRename.complete(())
              _ <- renamed.get
              caps <- server.capabilities
              after <- throughputOf(server, quickstart).map(measuredRates)
            } yield (before, after, caps)
          }
      }
    } yield {
      val (before, after, caps) = result
      assertEquals(before.distinct, List(firstRate))
      assertEquals(
        after.distinct,
        List(firstRate),
        "metadata-only update must not wipe MetricsBuffer history"
      )
      assertEquals(caps.clusters(quickstart).name, Some("Quickstart Renamed"))
    }
  }

  test("MetricsWiring.queryClients threads settings.callTimeout to OAuth token requests") {
    for {
      log <- FakeStructuredLogger[IO]
      result <- (
        exporter(_ => """{"status":"success","data":{"resultType":"vector","result":[]}}"""),
        exporter(_ => """{"access_token":"tok","expires_in":3600}""", delay = 2.seconds)
      ).tupled.use { case (prom, slowIssuer) =>
        val shortBudget = 350.millis
        val settings = querySettings(
          prom.url,
          UpstreamAuthConfig.OAuth(slowIssuer.url, "kui", Secret("secret"), None)
        ).copy(callTimeout = shortBudget)
        val metrics = MetricsConfig.Default.copy(sources = Map(quickstart -> settings))
        Resource
          .eval(MeterProvider.noop[IO].get("kui.metrics"))
          .flatMap(meter =>
            MetricsWiring.queryClients[IO](
              List(cluster(quickstart)),
              metrics,
              UrlPolicy.Dev,
              Telemetry.noop[IO],
              meter,
              log
            )
          )
          .use { clients =>
            for {
              started <- IO.monotonic
              answer <- clients(quickstart).probe(Instant.parse("2026-09-20T12:00:00Z")).timeout(3.seconds)
              elapsed <- IO.monotonic.map(_ - started)
            } yield (answer, elapsed)
          }
      }
    } yield {
      val (answer, elapsed) = result
      assertEquals(
        answer.left.map(_.code),
        Left(ErrorCode.Timeout),
        s"expected OAuth timeout failure, got $answer"
      )
      assert(elapsed < 1500.millis, s"OAuth token call took $elapsed instead of honoring 350ms callTimeout")
    }
  }

  test("MetricsWiring.collectors authenticates exposition scrapes and loads per-source TLS material") {
    val tokenCanary = "exporter-bearer-canary"
    val authObserved = new ConcurrentLinkedQueue[Option[String]]()

    val authExporter: Resource[IO, SafeUrl] =
      Resource
        .make(
          IO.blocking {
            val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
            val executor = Executors.newCachedThreadPool()
            server.setExecutor(executor)
            server.createContext(
              "/",
              (exchange: HttpExchange) =>
                try {
                  val header = Option(exchange.getRequestHeaders.getFirst("Authorization"))
                  val _ = authObserved.add(header)
                  if header.contains(s"Bearer $tokenCanary") then {
                    val bytes = exposition(31337.0).getBytes(StandardCharsets.UTF_8)
                    exchange.getResponseHeaders.add("Content-Type", "text/plain; version=0.0.4")
                    exchange.sendResponseHeaders(200, bytes.length.toLong)
                    exchange.getResponseBody.write(bytes)
                  } else {
                    exchange.sendResponseHeaders(401, -1L)
                  }
                } finally exchange.close()
            )
            server.start()
            (server, executor)
          }
        )((server, executor) =>
          IO.blocking {
            server.stop(0)
            val _ = executor.shutdownNow()
          }
        )
        .map((server, _) => SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/metrics"))

    val authCheck = authExporter.use { exporterUrl =>
      val settings = MetricsSourceSettings(
        url = exporterUrl,
        kind = MetricsSourceKind.Prometheus,
        callTimeout = 2.seconds,
        auth = UpstreamAuthConfig.Bearer(Secret(tokenCanary))
      )
      val metrics = MetricsConfig(
        scrapeInterval = 100.millis,
        retention = 24.hours,
        maxSamplesPerSeries = 5000,
        sources = Map(quickstart -> settings)
      )

      for {
        log <- FakeStructuredLogger[IO]
        rates <- wiring(metrics, UrlPolicy.Dev, log).use(server =>
          untilNonEmpty(throughputOf(server, quickstart).map(measuredRates), within = 10.seconds)
        )
      } yield {
        assertEquals(rates.distinct, List(31337.0))
        assert(authObserved.asScala.exists(_.contains(s"Bearer $tokenCanary")), authObserved.asScala.toList)
      }
    }

    val tlsCheck = FakeStructuredLogger[IO].flatMap { log =>
      val invalidTls = HttpTlsConfig(
        truststore = Some(
          HttpTrustStore(
            material = HttpStoreMaterial.Location("/nonexistent/kui-test-truststore.jks"),
            password = Secret("changeit"),
            format = HttpStoreFormat.Jks
          )
        ),
        keystore = None
      )
      val metrics = MetricsConfig(
        scrapeInterval = 100.millis,
        retention = 24.hours,
        maxSamplesPerSeries = 5000,
        sources = Map(
          quickstart -> MetricsSourceSettings(
            url = SafeUrl.unsafe("https://127.0.0.1:1/metrics"),
            kind = MetricsSourceKind.Prometheus,
            callTimeout = 2.seconds,
            tls = invalidTls
          )
        )
      )
      Resource
        .eval(MeterProvider.noop[IO].get("kui.metrics"))
        .flatMap(meter =>
          MetricsWiring.collectors[IO](
            List(cluster(quickstart)),
            metrics,
            UrlPolicy.Dev,
            Telemetry.noop[IO],
            meter,
            log
          )
        )
        .use(_ => IO.unit)
        .attempt
        .map(outcome =>
          assert(
            outcome.isLeft,
            "collectorFor must load settings.tls instead of silently discarding it for HttpTlsConfig.Default"
          )
        )
    }

    authCheck *> tlsCheck
  }

  test("MetricsWiring.queryClientFor sizes HttpTls pool from maxConcurrentQueries beyond default 10") {
    val highSettings = querySettings(SafeUrl.unsafe("http://127.0.0.1:1/prometheus")).copy(
      maxConcurrentQueries = 32
    )
    val lowSettings = querySettings(SafeUrl.unsafe("http://127.0.0.1:1/prometheus")).copy(
      maxConcurrentQueries = 1
    )
    assertEquals(MetricsWiring.queryTransportCapacity(highSettings), (32, 32))
    assertEquals(MetricsWiring.queryTransportCapacity(lowSettings), (1, 2))

    // Behavioral proof: 12 concurrent queries must all reach the server simultaneously before any reply is
    // written. An undersized default pool of 10 connections would deadlock/timeout at the barrier.
    val concurrency = 12
    val body =
      """{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,"1"]}]}}"""
    val barrierServer: Resource[IO, SafeUrl] =
      Resource
        .make(
          IO.blocking {
            val arrived = new CountDownLatch(concurrency)
            val closed = new CountDownLatch(1)
            val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
            val executor = Executors.newCachedThreadPool()
            server.setExecutor(executor)
            server.createContext(
              "/",
              (exchange: HttpExchange) =>
                try {
                  arrived.countDown()
                  val _ = arrived.await(5L, TimeUnit.SECONDS)
                  if closed.getCount > 0L then {
                    val bytes = body.getBytes(StandardCharsets.UTF_8)
                    exchange.getResponseHeaders.add("Content-Type", "application/json")
                    exchange.sendResponseHeaders(200, bytes.length.toLong)
                    exchange.getResponseBody.write(bytes)
                  }
                } finally exchange.close()
            )
            server.start()
            (server, executor, closed)
          }
        )((server, executor, closed) =>
          IO.blocking {
            closed.countDown()
            server.stop(0)
            val _ = executor.shutdownNow()
          }
        )
        .map((server, _, _) => SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/prometheus"))

    for {
      log <- FakeStructuredLogger[IO]
      results <- barrierServer.use { url =>
        val settings = querySettings(url).copy(
          callTimeout = 5.seconds,
          maxConcurrentQueries = concurrency
        )
        val metrics = MetricsConfig.Default.copy(sources = Map(quickstart -> settings))
        Resource
          .eval(MeterProvider.noop[IO].get("kui.metrics"))
          .flatMap(meter =>
            MetricsWiring.queryClients[IO](
              List(cluster(quickstart)),
              metrics,
              UrlPolicy.Dev,
              Telemetry.noop[IO],
              meter,
              log
            )
          )
          .use { clients =>
            val client = clients(quickstart)
            val at = Instant.parse("2026-09-20T12:00:00Z")
            (0 until concurrency).toList.parTraverse(i => client.probe(at.plusSeconds(i.toLong)))
          }
      }
    } yield {
      assertEquals(results.size, concurrency)
      assert(results.forall(_.isRight), results.toString)
    }
  }

  test(
    "MetricsWiring.queryClientFor wires OAuth through UpstreamCredentials.resilientResource with breaker"
  ) {
    val issuerHits = new AtomicInteger(0)
    val failingIssuer: Resource[IO, SafeUrl] =
      Resource
        .make(
          IO.blocking {
            val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
            val executor = Executors.newCachedThreadPool()
            server.setExecutor(executor)
            server.createContext(
              "/",
              (exchange: HttpExchange) =>
                try {
                  val _ = issuerHits.incrementAndGet()
                  val bytes = """{"error":"server_error"}""".getBytes(StandardCharsets.UTF_8)
                  exchange.getResponseHeaders.add("Content-Type", "application/json")
                  exchange.sendResponseHeaders(500, bytes.length.toLong)
                  exchange.getResponseBody.write(bytes)
                } finally exchange.close()
            )
            server.start()
            (server, executor)
          }
        )((server, executor) =>
          IO.blocking {
            server.stop(0)
            val _ = executor.shutdownNow()
          }
        )
        .map((server, _) => SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/oauth/token"))

    for {
      log <- FakeStructuredLogger[IO]
      observed <- (
        exporter(_ => """{"status":"success","data":{"resultType":"vector","result":[]}}"""),
        failingIssuer
      ).tupled.use { case (prom, issuerUrl) =>
        val settings = querySettings(
          prom.url,
          UpstreamAuthConfig.OAuth(issuerUrl, "kui", Secret("secret"), None)
        )
        val metrics = MetricsConfig.Default.copy(sources = Map(quickstart -> settings))
        Resource
          .eval(MeterProvider.noop[IO].get("kui.metrics"))
          .flatMap(meter =>
            MetricsWiring.queryClients[IO](
              List(cluster(quickstart)),
              metrics,
              UrlPolicy.Dev,
              Telemetry.noop[IO],
              meter,
              log
            )
          )
          .use { clients =>
            val client = clients(quickstart)
            val at = Instant.parse("2026-09-20T12:00:00Z")
            // Default UpstreamConfig failureThreshold = 5; 6th call must be short-circuited by breaker.
            (0 until 6).toList.traverse(i => client.probe(at.plusSeconds(i.toLong)))
          }
      }
      entries <- log.entries
    } yield {
      assertEquals(observed.size, 6)
      assert(observed.forall(_.isLeft), observed.toString)
      assertEquals(
        issuerHits.get(),
        5,
        "OAuth token client must trip its circuit breaker after 5 failures instead of dialing again"
      )
      val expectedTokenUpstream = MetricsWiring.queryTokenUpstreamName(quickstart)
      assert(
        entries.exists(e => e.message.contains(s"circuit for $expectedTokenUpstream is now open")),
        entries.map(_.message).toString
      )
    }
  }

  test(
    "MetricsWiring.makeWith registers zero CacheMetrics or PrometheusQueryMetrics for unconfigured kinds"
  ) {
    def recordInstruments(metrics: MetricsConfig): IO[List[String]] =
      for {
        instruments <- IO.delay(new ConcurrentLinkedQueue[String]())
        noop = OpenTelemetry.noop()
        recordingMeter = new RecordingJavaMeter(noop.getMeter(MetricsWiring.Instrumentation), instruments)
        jOtel = new OpenTelemetry {
          def getTracerProvider: JTracerProvider = noop.getTracerProvider
          def getPropagators: ContextPropagators = noop.getPropagators
          override def getMeterProvider: JMeterProvider = new JMeterProvider {
            def meterBuilder(instrumentationScopeName: String): JMeterBuilder =
              if instrumentationScopeName == MetricsWiring.Instrumentation then
                new JMeterBuilder {
                  def setSchemaUrl(schemaUrl: String): JMeterBuilder = this
                  def setInstrumentationVersion(instrumentationScopeVersion: String): JMeterBuilder = this
                  def build(): JMeter = recordingMeter
                }
              else noop.getMeterProvider.meterBuilder(instrumentationScopeName)
          }
        }
        otel <- OtelJava.fromJOpenTelemetry[IO](jOtel)
        telemetry = Telemetry.fromProviders(otel.tracerProvider, otel.meterProvider)
        logger <- FakeStructuredLogger[IO]
        _ <- MetricsWiring
          .makeWith[IO](List(cluster(quickstart)), metrics, UrlPolicy.Dev, telemetry, codec, logger)
          .use(_ => IO.unit)
      } yield instruments.asScala.toList

    val promOnly =
      metricsConfig(SafeUrl.unsafe("http://127.0.0.1:1/metrics"), kind = MetricsSourceKind.Prometheus)
    val apiOnly = MetricsConfig.Default.copy(
      sources = Map(quickstart -> querySettings(SafeUrl.unsafe("http://127.0.0.1:1/prometheus")))
    )
    val queryMetricSet = PrometheusQueryMetrics.metricNames.toSet

    for {
      noSources <- recordInstruments(MetricsConfig.Default)
      onlyExposition <- recordInstruments(promOnly)
      onlyQueryApi <- recordInstruments(apiOnly)
    } yield {
      assertEquals(noSources.filter(queryMetricSet.contains), Nil, noSources.toString)
      assertEquals(noSources.filter(_.startsWith("kui.cache.")), Nil, noSources.toString)

      assertEquals(onlyExposition.filter(queryMetricSet.contains), Nil, onlyExposition.toString)
      assert(onlyExposition.exists(_.startsWith("kui.cache.")), onlyExposition.toString)

      assertEquals(onlyQueryApi.filter(_.startsWith("kui.cache.")), Nil, onlyQueryApi.toString)
      assertEquals(onlyQueryApi.filter(queryMetricSet.contains).toSet, queryMetricSet)
    }
  }

  test("MetricsWiring.liveSources resolves profile and port atomically under concurrent cluster removal") {
    val port: MetricsSourcePort[IO] = new MetricsSourcePort[IO] {
      def throughput(range: ThroughputRange, endingAt: Instant) =
        IO.pure(Right(ThroughputSeries.absent(range, endingAt)))
      def latency(range: ThroughputRange, endingAt: Instant) =
        IO.pure(Right(LatencySeries.absent(range, endingAt)))
      def requestHandlers(asOf: Instant) = IO.pure(Right(Observed(RequestHandlerReading.Empty, asOf)))
      def producers(count: Int, asOf: Instant) = IO.pure(Right(Observed(TopProducers.Empty, asOf)))
      def recordSize(asOf: Instant) = IO.pure(Right(Observed(RecordSizeReading.Empty, asOf)))
    }
    val queryClient = new InertQueryClient
    val cfg = cluster(quickstart)
    val metrics = metricsConfig(SafeUrl.unsafe("http://127.0.0.1:1/metrics"))

    for {
      reads <- Ref.of[IO, Int](0)
      // Simulate a live removal immediately after the first snapshot read: a split two-step
      // `profile` + `source` caller would see Some(profile) then None(port) -> HTTP 200 NotMeasured.
      flapping = reads.getAndUpdate(_ + 1).map {
        case 0 =>
          Map(
            quickstart -> (
              cfg,
              MetricsWiring.ClusterSourceEntry[IO](Some(port), Some(queryClient))
            )
          )
        case _ =>
          Map.empty[ClusterId, (ClusterConfig, MetricsWiring.ClusterSourceEntry[IO])]
      }
      sources = MetricsWiring.liveSources[IO](flapping, metrics)
      useCases = MetricsUseCases.make[IO](sources, metrics.scrapeInterval)
      first <- useCases.throughput(quickstart, ThroughputRange.Last24Hours)
      second <- useCases.throughput(quickstart, ThroughputRange.Last24Hours)
      totalReads <- reads.get
      // Also verify PrometheusQuerySources lookup works on a steady snapshot.
      steady = MetricsWiring.liveSources[IO](
        IO.pure(
          Map(
            quickstart -> (
              cfg,
              MetricsWiring.ClusterSourceEntry[IO](Some(port), Some(queryClient))
            )
          )
        ),
        metrics
      )
      gotQuery <- steady.queryClient(quickstart)
    } yield {
      assert(first.exists(_.isInstanceOf[MetricsReading.Measured[?]]), s"expected Measured, got $first")
      assertEquals(second.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(totalReads, 2, "each resolve must read live state exactly once")
      assertEquals(gotQuery.map(_ eq queryClient), Some(true))
    }
  }
}

final private class RecordingJavaMeter(
    delegate: JMeter,
    names: ConcurrentLinkedQueue[String]
) extends JMeter {
  def counterBuilder(name: String) = {
    val _ = names.add(name)
    delegate.counterBuilder(name)
  }
  def upDownCounterBuilder(name: String) = {
    val _ = names.add(name)
    delegate.upDownCounterBuilder(name)
  }
  def histogramBuilder(name: String) = {
    val _ = names.add(name)
    delegate.histogramBuilder(name)
  }
  def gaugeBuilder(name: String) = {
    val _ = names.add(name)
    delegate.gaugeBuilder(name)
  }
}

final private class InertQueryClient extends PrometheusQueryClient[IO] {

  private val unused: Either[KuiError, Nothing] =
    Left(InfrastructureError.Unreachable("prometheus", "unused test client"))

  def probe(at: Instant): IO[Either[KuiError, PrometheusProbe]] = IO.pure(unused)

  def instant(
      query: CompiledPromQuery,
      at: Instant
  ): IO[Either[KuiError, QueryAnswer[InstantQueryResult]]] = IO.pure(unused)

  def range(
      query: CompiledPromQuery,
      from: Instant,
      to: Instant,
      step: FiniteDuration
  ): IO[Either[KuiError, QueryAnswer[RangeQueryResult]]] = IO.pure(unused)
}
