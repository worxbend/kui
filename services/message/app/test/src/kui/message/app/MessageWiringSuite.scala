package kui.message.app

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.kernel.Resource
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.common.CompletableResultCode
// `export` is a Scala 3 keyword, so the package that holds the SDK's reader interfaces needs backticks.
import io.opentelemetry.sdk.metrics.`export`.{
  AggregationTemporalitySelector,
  CollectionRegistration,
  MetricReader
}
import io.opentelemetry.sdk.metrics.data.{AggregationTemporality, MetricData}
import io.opentelemetry.sdk.metrics.{InstrumentType, SdkMeterProvider}
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.oteljava.metrics.Metrics
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}

import kui.cache.CacheMetrics
import kui.config.{
  ClusterConfig,
  MaskingConfig,
  RegistryAuthConfig,
  SafeUrl,
  SchemaRegistrySettings,
  UrlPolicy
}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.serde.{SerdeName, Target}
import kui.kernel.{ClusterId, Secret, TopicName}
import kui.observability.{MetricNames, Telemetry}
import kui.security.masking.{KeepEnds, MaskingKind, MaskingRule}
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.security.{JwsPrincipalCodec, PrincipalCodec, SigningKey}
import kui.serde.DeserializeResult
import kui.serde.confluent.{AvroPayload, SchemaRegistry, SchemaRegistrySerdeFactory, WireFormat}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The cursor-signing key, and the two numbers this composition root pins.
  *
  * `services/message/app` declared a test module in `build.mill` and shipped no test source, so the whole of
  * this file was ungated: a cursor is trusted precisely because it was signed, and a key that was a literal —
  * or sixteen bytes instead of thirty-two — would let anyone mint a cursor naming any cluster with every
  * suite in the repository green.
  */
final class MessageWiringSuite extends KuiIOSuite {

  test("each process's cursor key is freshly random, and never a literal") {
    // Two keys, taken the way the composition root takes one. Equal keys mean either a constant or a
    // seeded generator; both are the failure `newCursorKey`'s own docstring argues against.
    for {
      first <- MessageWiring.newCursorKey[IO]
      second <- MessageWiring.newCursorKey[IO]
    } yield {
      assertEquals(first.value.length, MessageWiring.CursorKeyBytes)
      assert(
        !java.util.Arrays.equals(first.value, second.value),
        "two cursor keys minted in one process were identical, so the key is predictable"
      )
      assert(
        first.value.exists(_ != 0.toByte),
        "the cursor key is all zeroes, which is a literal wearing a random's clothes"
      )
    }
  }

  test("the key is 256 bits, which is the block size HMAC-SHA256 wants") {
    // Written out rather than read from the constant, for the reason `SchemaWiringSuite` gives: a case
    // that reads the constant it is checking passes at every value of it.
    assertEquals(MessageWiring.CursorKeyBytes, 32)
  }

  test("the service and its instrumentation are named the same thing everywhere") {
    // A dashboard filtering on the meter's scope and a log search filtering on `service.name` have to
    // agree; nothing else in this repository compares them.
    assertEquals(MessageWiring.Instrumentation, "kui.message")
    assertEquals(kui.message.api.MessageApi.Id.value, "message")
    assertEquals(ClusterSerdeFactories.Attribution.value, "message")
  }

  test("the serde profile version is one, because a restart is what changes a static profile") {
    // It keys the serde registry's caches. Moving it without moving the cache keys would serve a
    // decoded record from the previous profile; it starts mattering when profiles become editable.
    assertEquals(MessageWiring.ProfileVersion, 1L)
  }

  // ------------------------------------------------------------------ the start-up line about masking

  /** A cluster whose masking rules name the things an operator would least like printed. */
  private def masked(rules: List[MaskingRule]): ClusterConfig =
    ClusterConfig(
      id = ClusterId.unsafe("prod"),
      name = "Production",
      bootstrapServers = BootstrapServers.unsafe("prod-broker:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default,
      masking = MaskingConfig(rules)
    )

  private val twoRules: List[MaskingRule] = List(
    MaskingRule(
      MaskingKind.Mask("*", KeepEnds(0, 4)),
      Some(NonEmptyList.of("nationalInsuranceNumber")),
      None,
      None,
      Some("payments\\.settlements".r)
    ),
    MaskingRule(MaskingKind.Remove, None, Some(".*[Pp]assword.*".r), None, None)
  )

  test("the start-up line says how many masking rules are in force and names none of them") {
    // W9-06/F3. `MaskingConfig.toString` makes this choice and `MaskingConfigSuite` asserts it; this is the
    // SECOND place that prints the same fact, it is the one an operator reads in `docker logs`, and it had
    // no case anywhere. Changing `${cluster.masking.rules.size}` to `${cluster.masking.rules}` left the
    // scoped suite and `./scripts/run-tests.sh` green while printing every masked field name and topic
    // pattern into the log — a shortlist of exactly where this cluster's secrets are, published by the
    // process that exists to hide them.
    //
    // The assertion is over the rendered line rather than over a substring of the roster, because
    // `MaskingRule` is a case class and its own `toString` is what the mutation reaches for.
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring.describeMasking[IO](List(masked(twoRules)), logger)
      entries <- logger.entries
    } yield {
      assertEquals(entries.map(_.level), List("info"))

      val line = entries.head.message
      assert(line.contains("2 rule(s)"), clue = line)
      assert(line.contains("prod"), clue = line)
      assert(!line.contains("nationalInsuranceNumber"), clue = line)
      assert(!line.contains("payments"), clue = line)
      assert(!line.contains("[Pp]assword"), clue = line)
      // And no rule rendered as itself. `MaskingRule` is a case class, so the roster reaches the log
      // through its generated `toString` — which is what the one-word mutation prints. The kinds are as
      // telling as the field names: "this cluster removes something" is itself a fact about the data.
      assert(!line.contains("MaskingRule("), clue = line)
      assert(!line.contains("KeepEnds"), clue = line)
      // W10-04/F3, closed by W10-A2. The count and the absent roster were asserted and the *claim* was
      // not: inverting the sentence to "Masking is also applied on produce and resend" left this case, the
      // scoped suite and `./scripts/run-tests.sh` green. It is the half of the line an operator acts on —
      // the difference between "the topic still holds the real value" and "producing through KUI is safe"
      // — and the same sentence is published in `docs/operations/configuration.md`, so with nothing
      // reading either the two could disagree silently and both look authoritative.
      assert(line.contains("never applied on produce"), clue = line)
      assert(line.contains("resend"), clue = line)
    }
  }

  test("the mask this process browses through records kui.masking.applied to a real meter") {
    // W10-04/F2, THE RULE THIS PACKET OWNS, and wave 10 could only guard it by reading source text.
    // `MessageWiring` is the only place that decides which `MaskingMetrics` the running process gets, and
    // nothing asserted the choice: `MaskingMetrics.otel4s[F](meter)` -> `MaskingMetrics.noop[F].pure[F]`
    // is one compiling, -Werror-clean line under which `kui.masking.applied` is never emitted in
    // production while all 1,442 cases of this service stay green. `MaskingMetricsSuite` drives the real
    // adapter directly and `ConfiguredRecordMaskingSuite` drives a counting fake; neither can see which
    // one RUNS, because neither is reached from the composition root.
    //
    // `maskingFor` is the seam W10-04 named, landed here: it is the production expression, `private[app]`
    // the way `describeMasking` is, and this case takes it, hands it a meter over an in-memory SDK reader,
    // masks a topic through what comes back and reads the point off the meter. The assertion is about
    // what the process HOLDS rather than about either adapter on its own, so the one-word mutation has
    // nowhere left to hide.
    val reader = new CollectingMetricReader

    for {
      meter <- recordingMeter(reader)
      masking <- MessageWiring.maskingFor[IO](List(masked(twoRules)), meter)
      // `payments.settlements` is what `twoRules`' first rule scopes itself to, so this is a read on
      // which a rule really is in force — the only shape on which the series is written at all.
      _ <- masking.forTopic(ClusterId.unsafe("prod"), TopicName.unsafe("payments.settlements"))
    } yield {
      val points = applications(reader.collected)

      assert(
        points.nonEmpty,
        "nothing recorded kui.masking.applied for a masked read, so this process holds a silent adapter"
      )
      // Both halves of the record, because `ConfiguredRecordMasking` decides them separately and the
      // second rule of `twoRules` is unscoped, so it reaches the keys as well as the values.
      assertEquals(
        points.map(_(MetricNames.Attr.Target)).sorted,
        List(Target.Key.label, Target.Value.label).sorted
      )
      // And the attributes an operator's panel filters on, which a noop and a mis-labelled adapter both
      // fail differently: `MaskingMetricsSuite` owns that argument and this is the process-level echo.
      points.foreach { attributes =>
        assertEquals(attributes(MetricNames.Attr.Cluster), "prod")
        assertEquals(attributes(MetricNames.Attr.Topic), "payments.settlements")
      }
    }
  }

  test("the two metric families with no seam are still constructed, read off the composition root") {
    // `CacheMetrics` and `FilterMetrics` are wired beside the masking metrics and have the same defect
    // and no seam of their own: nothing they feed is reachable from this module without building a Kafka
    // consumer and a CEL engine. So they keep wave 10's source read, which is second best and is said so
    // plainly here rather than left to look like a real assertion. `MaskingMetrics` is deliberately NOT
    // in this list any more — the case above is the real thing, and leaving it here as well would let a
    // reader think the source read is what gates it.
    val wiring = wiringSource

    // AND THE SEAM'S USE, which is the half the case above cannot reach. `maskingFor` is driven in
    // isolation there, so `make`'s `masking <- Resource.eval(maskingFor[F](clusters, meter))` replaced by
    // an inline `MaskingMetrics.noop[F]` construction -- leaving `maskingFor` in the file, compiling,
    // -Werror-clean and simply uncalled -- left `./mill -k services.message.__.test` at 1442/1442 SUCCESS.
    // That is W10-04/F2's actual defect, the running process holding a silent adapter, reachable again in
    // one edit that never touches the function the assertion reads. Filed as W11-05/V-1. Wave 10's source
    // read, `wiring.contains("MaskingMetrics.otel4s")`, had exactly this reach over the whole file and was
    // narrowed to the two families when the seam landed; this puts the call site back under a gate.
    assert(
      wiring.contains("maskingFor[F](clusters, meter)"),
      "MessageWiring.make no longer calls maskingFor, so the seam the case above drives is not the one " +
        "the running process holds and kui.masking.applied can go silent in production with this " +
        "service's whole suite green"
    )

    List("CacheMetrics", "FilterMetrics").foreach { family =>
      assert(
        wiring.contains(s"$family.otel4s"),
        s"MessageWiring no longer constructs $family.otel4s, so nothing in this process writes its series"
      )
      assert(
        !wiring.contains(s"$family.noop"),
        s"MessageWiring wires $family.noop into the running service, which records nothing at all"
      )
    }
  }

  test("a cluster that configures no masking says nothing at all, rather than saying zero") {
    // One line per cluster that masks, and silence for the rest. A "0 rule(s)" line on every cluster of a
    // deployment that masks nothing is noise an operator learns to skip, which is how the line that
    // matters gets skipped too.
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring.describeMasking[IO](List(masked(Nil), masked(twoRules)), logger)
      entries <- logger.entries
    } yield assertEquals(entries.size, 1, clue = entries.map(_.message).mkString("\n"))
  }

  // ------------------------------------------------------------------- the service's own permission flags

  test("the permission check fails closed on a cluster this process does not configure") {
    val writable = masked(Nil)
    val readOnly = masked(Nil).copy(id = ClusterId.unsafe("archive"), readOnly = true)
    val flags = MessageWiring.clusterFlagsFor(List(writable, readOnly))

    assertEquals(flags(ClusterId.unsafe("prod")), ClusterFlags(readOnly = false))
    assertEquals(flags(ClusterId.unsafe("archive")), ClusterFlags(readOnly = true))
    assertEquals(
      flags(ClusterId.unsafe("nowhere")),
      ClusterFlags(readOnly = true),
      clue = "an unknown cluster was treated as writable, so an altering request against it fails open"
    )
    assertEquals(MessageWiring.clusterFlagsFor(Nil)(ClusterId.unsafe("prod")), ClusterFlags(readOnly = true))
  }

  test("the serde source this process decodes through records to a real serde metrics adapter") {
    // `ClusterSerdeSource`'s one-argument constructor wires `SerdeMetrics.noop`, under which
    // `kui.serde.deserialize.failures` and `kui.serde.autodetected` are never written in production.
    val wiring = wiringSource
    assert(wiring.contains("SerdeMetrics.otel4s[F](meter)"), "MessageWiring no longer builds SerdeMetrics")
    assert(
      wiring.contains("new ClusterSerdeSource[F](serdes, serdeMetrics)"),
      "MessageWiring builds ClusterSerdeSource without the real serde metrics"
    )
    assert(!wiring.contains("SerdeMetrics.noop"), "MessageWiring wires SerdeMetrics.noop")
  }

  test("the permission check is wired through the fail-closed flags") {
    assert(wiringSource.contains("clusterFlagsFor(clusters)"), "RbacGuard is not wired via clusterFlagsFor")
  }

  // ----------------------------------------------------------------- per-cluster registry pool isolation

  test("the pool each registry gets matches SchemaWiring.TransportCapacity and the 16-slot bulkhead") {
    assertEquals(MessageWiring.TransportCapacity.finite, 16)
    assertEquals(MessageWiring.TransportCapacity.streaming, 1)
    assertEquals(MessageWiring.TransportCapacity.queuedPerPool, 4)
    assertEquals(MessageWiring.MaxQueuedPerRegistry, 4)
  }

  test(
    "a stalled Schema Registry on one cluster holds only its own pool, so a healthy cluster keeps decoding"
  ) {
    // Regression for a single shared HttpTls pool of 10 connections behind every cluster's
    // SchemaRegistrySerdeFactory: exhausting all 10 slots on Cluster A starved Cluster B until Cluster B
    // timed out and opened its own circuit breaker.
    val stalledId = ClusterId.unsafe("stalled")
    val healthyId = ClusterId.unsafe("healthy")
    val bareId = ClusterId.unsafe("bare")
    val topic = TopicName.unsafe("orders")
    val sharedPool = kui.http.upstream.HttpTls.Capacity().finite
    val stringSchema = AvroPayload.parse("\"string\"").fold(why => fail(why), identity)
    val encodedHello = AvroPayload.encode(stringSchema, "\"hello\"").fold(why => fail(why), identity)

    def framedPayload(schemaId: Int): Array[Byte] = WireFormat.frame(schemaId, encodedHello)

    (loopbackRegistry(stallLookups = true), loopbackRegistry(stallLookups = false)).tupled.use {
      (stalled, healthy) =>
        val clusters = List(
          registryCluster(stalledId.value, Some(loopbackSettings(stalled, 30.seconds))),
          registryCluster(healthyId.value, Some(loopbackSettings(healthy, 3.seconds))),
          registryCluster(bareId.value, None)
        )

        FakeStructuredLogger[IO].flatMap { logger =>
          MessageWiring
            .serdesFor[IO](clusters, UrlPolicy.Dev, Telemetry.noop[IO], logger, CacheMetrics.noop[IO])
            .use { serdesByCluster =>
              val stalledSerdes = serdesByCluster(stalledId)
              val healthySerdes = serdesByCluster(healthyId)
              val bareSerdes = serdesByCluster(bareId)

              for {
                stalledSerde <- stalledSerdes
                  .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                  .map(_.fold(err => fail(s"stalled cluster serde unavailable: $err"), identity))
                stalledDecoder <- stalledSerde.deserializer(topic, Target.Value)
                healthySerde <- healthySerdes
                  .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                  .map(_.fold(err => fail(s"healthy cluster serde unavailable: $err"), identity))
                healthyDecoder <- healthySerde.deserializer(topic, Target.Value)
                bareResolved <- bareSerdes.resolve(topic, Target.Value, None)
                // Hold more requests in flight against the stalled registry than the old shared pool had.
                hung <- (1 to (sharedPool + 2)).toList
                  .parTraverse_(id => stalledDecoder.deserialize(Nil, framedPayload(id)).void)
                  .start
                _ <- eventually(IO(stalled.arrived.get))(_ >= sharedPool)
                concurrent <- (1 to 4).toList
                  .parTraverse(id => healthyDecoder.deserialize(Nil, framedPayload(id)))
                // Sequential burst afterwards: a breaker opened by pool starvation would refuse these.
                sequential <- (5 to 10).toList
                  .traverse(id => healthyDecoder.deserialize(Nil, framedPayload(id)))
                _ <- hung.cancel
                entries <- logger.entries
              } yield {
                assert(bareResolved.isRight, s"bare cluster should keep built-in serdes: $bareResolved")
                (concurrent ++ sequential).foreach {
                  case Right(DeserializeResult(value, _, _)) => assertEquals(value, "\"hello\"")
                  case other => fail(s"healthy cluster decode failed under sibling stall: $other")
                }
                assert(
                  !entries.exists(_.message == s"circuit for ${SchemaRegistry.UpstreamName} is now open"),
                  clue = entries.map(_.message)
                )
              }
            }
        }
    }
  }

  test("MessageWiring.make allocates SSE browse instruments once at startup") {
    val codec: PrincipalCodec[IO] =
      JwsPrincipalCodec
        .make[IO](
          NonEmptyList.of(
            SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
          ),
          "kui-gateway"
        )
        .getOrElse(fail("test key too short"))

    for {
      streamMeterLookups <- Ref.of[IO, Int](0)
      telemetry = new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
        def meter(name: String): IO[Meter[IO]] =
          IO.whenA(name == "kui.stream")(streamMeterLookups.update(_ + 1)) *>
            MeterProvider.noop[IO].get(name)
      }
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring
        .make[IO](
          clusters = List(registryCluster("bare", None)),
          rbac = RbacPolicy.Disabled,
          cursorKey = None,
          telemetry = telemetry,
          principals = codec,
          logger = logger
        )
        .use(_ => IO.unit)
      lookups <- streamMeterLookups.get
    } yield assertEquals(lookups, 1)
  }

  private def registryCluster(id: String, registry: Option[SchemaRegistrySettings]): ClusterConfig =
    ClusterConfig(
      id = ClusterId.unsafe(id),
      name = id,
      bootstrapServers = BootstrapServers.unsafe("broker:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default,
      schemaRegistry = registry
    )

  private def loopbackSettings(at: LoopbackRegistry, callTimeout: FiniteDuration): SchemaRegistrySettings =
    SchemaRegistrySettings(
      urls = NonEmptyList.one(at.url),
      auth = RegistryAuthConfig.Anonymous,
      callTimeout = callTimeout
    )

  /** A loopback Schema Registry: always answers the startup probe subject with 404 so the serde builds, and
    * on `/schemas/ids/<id>` either stalls forever (holding a connection) or answers with Avro `"string"`.
    */
  final private class LoopbackRegistry(val url: SafeUrl, val arrived: AtomicInteger)

  private def loopbackRegistry(stallLookups: Boolean): Resource[IO, LoopbackRegistry] =
    for {
      pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
        IO.blocking(pool.shutdownNow()).void
      )
      release <- Resource.eval(IO.delay(new CountDownLatch(1)))
      arrived <- Resource.eval(IO.delay(new AtomicInteger(0)))
      server <- Resource.make(
        IO.blocking {
          val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          server.setExecutor(pool)
          server.createContext(
            "/",
            (exchange: HttpExchange) => {
              val _ = exchange.getRequestBody.readAllBytes()
              val path = exchange.getRequestURI.getPath
              if path.contains(SchemaRegistrySerdeFactory.ProbeSubject) then {
                val body = """{"error_code":40401,"message":"Subject not found"}""".getBytes(
                  StandardCharsets.UTF_8
                )
                exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                exchange.sendResponseHeaders(404, body.length.toLong)
                exchange.getResponseBody.write(body)
                exchange.close()
              } else if stallLookups then {
                val _ = arrived.incrementAndGet()
                val _ = release.await(60L, TimeUnit.SECONDS)
                exchange.close()
              } else {
                val _ = arrived.incrementAndGet()
                val body = """{"schema":"\"string\"","schemaType":"AVRO"}""".getBytes(StandardCharsets.UTF_8)
                exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                exchange.sendResponseHeaders(200, body.length.toLong)
                exchange.getResponseBody.write(body)
                exchange.close()
              }
            }
          )
          server.start()
          server
        }
      )(server => IO.blocking(server.stop(0)))
      _ <- Resource.onFinalize(IO.delay(release.countDown()))
    } yield new LoopbackRegistry(SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}"), arrived)

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] =
    read
      .flatMap(value =>
        if holds(value) then IO.pure(value) else IO.sleep(10.millis) >> eventually(read)(holds)
      )
      .timeout(10.seconds)

  /** An otel4s meter over an SDK that keeps its points in memory, for `reader` to hand back.
    *
    * Built from `opentelemetry-sdk-metrics` and `otel4s-oteljava`, both of which reach this module through
    * `libs/observability`'s own compile dependencies. The testkit artifact every other suite in this
    * repository uses for the same job — `otel4s-oteljava-testkit`, and `OtelJavaTestkit.inMemory` — is not on
    * this module's classpath, and adding it is an edit to `build.mill`, which belongs to another packet this
    * wave. Thirty lines of reader beats a cross-packet dependency for a gate that has waited a wave already;
    * the note is here so whoever adds the artifact knows this can collapse into two lines.
    */
  private def recordingMeter(reader: CollectingMetricReader): IO[org.typelevel.otel4s.metrics.Meter[IO]] =
    Metrics
      .fromJOpenTelemetry[IO](
        OpenTelemetrySdk
          .builder()
          .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
          .build()
      )
      .meterProvider
      .get(MessageWiring.Instrumentation)

  /** The attributes of every recorded point of `kui.masking.applied`. */
  private def applications(metrics: List[MetricData]): List[Map[String, String]] =
    metrics
      .filter(_.getName == MetricNames.MaskingApplied)
      .flatMap(_.getLongSumData.getPoints.asScala.toList)
      .map(point => point.getAttributes.asMap.asScala.map((key, value) => key.getKey -> value.toString).toMap)

  /** A metric reader that collects on demand instead of exporting.
    *
    * The SDK hands a `CollectionRegistration` to every registered reader and that object is the only way to
    * pull the recorded points out of a meter provider, so this keeps it and exposes one call. Cumulative
    * temporality because the assertion is "was this ever recorded", and a delta reader answers that only if
    * you ask before the next collection.
    */
  final private class CollectingMetricReader extends MetricReader {

    private val registration: AtomicReference[CollectionRegistration] =
      new AtomicReference(CollectionRegistration.noop())

    def register(collection: CollectionRegistration): Unit = registration.set(collection)

    def getAggregationTemporality(instrument: InstrumentType): AggregationTemporality =
      AggregationTemporalitySelector.alwaysCumulative().getAggregationTemporality(instrument)

    def forceFlush(): CompletableResultCode = CompletableResultCode.ofSuccess()

    def shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()

    def collected: List[MetricData] = registration.get().collectAllMetrics().asScala.toList
  }

  /** The composition root's own text, for the two claims about it that have no seam to be made through. */
  private def wiringSource: String = {
    val start = Path.of("").toAbsolutePath
    val root = Iterator
      .iterate(Option(start))(_.flatMap(path => Option(path.getParent)))
      .takeWhile(_.isDefined)
      .flatten
      .find(candidate => Files.exists(candidate.resolve("build.mill")))
      .getOrElse(fail(s"no build.mill above $start, so the repository root could not be found"))

    val file = root.resolve("services/message/app/src/kui/message/app/MessageWiring.scala")
    if Files.isRegularFile(file) then Files.readString(file)
    else fail(s"$file is read by this suite and does not exist")
  }
}
