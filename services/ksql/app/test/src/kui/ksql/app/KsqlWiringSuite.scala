package kui.ksql.app

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.data.NonEmptyList
import cats.effect.kernel.Resource
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import fs2.Stream
import io.circe.Printer
import io.circe.parser.parse
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.config.{ClusterConfig, KsqlSettings, LiveClusterState, SafeUrl, UpstreamAuthConfig, UrlPolicy}
import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, RoleName, Secret, UserName}
import kui.ksql.api.KsqlApi
import kui.ksql.application.*
import kui.ksql.contract.dto.StatementRequestDto
import kui.ksql.contract.dto.StatementRequestDto.given
import kui.ksql.domain.*
import kui.ksql.infrastructure.ConfiguredKsqlSource
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac.*
import kui.testkit.fakes.FakeStructuredLogger

/** The composition root's decisions, as values.
  *
  * `upstreamConfig`, `tokenUpstreamConfig`, `signingKey` and `startupLog` are `private[app]` for the reason
  * `SchemaWiring`'s seam is: reaching them through `make` would need a ksqlDB to dial, so the alternative to
  * these cases is nothing at all — which is what "the token endpoint gets its own upstream" had before the
  * keyword was added.
  */
final class KsqlWiringSuite extends CatsEffectSuite {

  private val cluster = ClusterId.unsafe("prod-eu")

  private val settings = KsqlSettings(
    urls = NonEmptyList.of(SafeUrl.unsafe("http://ksqldb-1:8088"), SafeUrl.unsafe("http://ksqldb-2:8088")),
    auth = UpstreamAuthConfig.Anonymous,
    callTimeout = 7.seconds,
    streamTimeout = 11.minutes
  )

  private def configOf(ksql: Option[KsqlSettings]): ClusterConfig =
    ClusterConfig(
      id = cluster,
      name = "Production EU",
      bootstrapServers = BootstrapServers.unsafe("broker:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default,
      ksql = ksql
    )

  test("the calls upstream is aimed at the ksqlDB's own addresses, with the call budget") {
    // `callTimeout` and **not** `streamTimeout`: this is the budget for the requests that finish. Aiming
    // it at the stream timeout would give an object listing eleven minutes to answer, which is a screen
    // that hangs rather than one that says the server is slow.
    val config = KsqlWiring.upstreamConfig(cluster, settings, UrlPolicy.Strict)

    assertEquals(config.urls, settings.urls)
    assertEquals(config.callTimeout, 7.seconds)
    assertNotEquals(config.callTimeout, settings.streamTimeout)
    assertEquals(config.maxConcurrent, KsqlWiring.MaxConcurrentPerServer)
    // Named per cluster, because a dashboard that said "ksqldb is failing" would not say whose.
    assert(clue(config.name).endsWith(cluster.value))
  }

  test("the token endpoint's upstream is aimed at the issuer and at nothing else") {
    // The rule this seam exists for: aimed at `settings.urls` instead, every case in this service stays
    // green and KUI posts a client secret to a ksqlDB server.
    val issuer = SafeUrl.unsafe("https://issuer.example/token")
    val config = KsqlWiring.tokenUpstreamConfig(cluster, settings, issuer, UrlPolicy.Strict)

    assertEquals(config.urls, NonEmptyList.one(issuer))
    assertEquals(config.urls.toList.intersect(settings.urls.toList), Nil)
    assert(clue(config.name).startsWith(kui.ksql.infrastructure.KsqlCredentials.TokenUpstreamName))
    // A token request is a POST and a duplicate one costs an extra token rather than an extra side effect.
    assertEquals(config.maxRetries, 1)
  }

  private val validCursorKey: Secret[String] =
    Secret("test-cursor-key-of-at-least-32-bytes!")

  test("a configured cursor key is used, and the line says so") {
    val configured = "a-configured-secret-of-32-bytes!"
    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring.signingKey[IO](Some(Secret(configured)), logger).flatMap { key =>
        logger.entries.map { entries =>
          assertEquals(new String(key.value, "UTF-8"), configured)
          assert(clue(entries.map(_.message)).exists(_.contains("configured kui.streaming.cursorKey")))
        }
      }
    }
  }

  test("a configured cursor key shorter than MinCursorKeyBytes is rejected without leaking the secret") {
    val canary = "too-short-secret-canary"
    FakeStructuredLogger[IO].flatMap { logger =>
      for {
        empty <- KsqlWiring.signingKey[IO](Some(Secret("")), logger).attempt
        short <- KsqlWiring.signingKey[IO](Some(Secret(canary)), logger).attempt
      } yield {
        assert(empty.left.exists(_.isInstanceOf[IllegalArgumentException]), clue = empty)
        assert(short.left.exists(_.isInstanceOf[IllegalArgumentException]), clue = short)
        assert(
          !short.left.exists(err => Option(err.getMessage).exists(_.contains(canary))),
          clue = short
        )
      }
    }
  }

  test("an unconfigured cursor key is generated and the consequence is logged rather than hidden") {
    // Its consequence is invisible until a second replica exists: a plan minted by one process is refused
    // by the other, and the operator sees a confirmation that will not confirm. A silent fallback is how
    // that becomes a bug report about ksqlDB.
    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring.signingKey[IO](None, logger).flatMap { key =>
        logger.entries.map { entries =>
          assertEquals(key.value.length, 32)
          val line = entries.map(_.message).mkString(" ")
          assert(clue(line).contains("second replica"))
          assert(clue(line).contains("restart"))
        }
      }
    }
  }

  test("two generated keys differ, so the fallback is a key and not a constant") {
    FakeStructuredLogger[IO].flatMap(logger =>
      for {
        first <- KsqlWiring.signingKey[IO](None, logger)
        second <- KsqlWiring.signingKey[IO](None, logger)
      } yield assert(!first.value.sameElements(second.value))
    )
  }

  test("a deployment with a ksqlDB logs its address, its mechanism and its stream budget") {
    // "Which ksqlDB is this reading?" is the first question asked when the screen shows something
    // unexpected, and after the fact it is unanswerable unless the process said so at startup.
    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring.startupLog[IO](List(configOf(Some(settings))), logger) >> logger.entries.map { entries =>
        assertEquals(entries.size, 1)
        val context = entries.head.context

        assertEquals(context.get("cluster.id"), Some(cluster.value))
        assertEquals(context.get("ksql.urls"), Some("http://ksqldb-1:8088,http://ksqldb-2:8088"))
        assertEquals(context.get("ksql.auth"), Some(UpstreamAuthConfig.Anonymous.describe))
        assertEquals(context.get("ksql.streamTimeout"), Some(11.minutes.toString))
      }
    }
  }

  test("a deployment with no ksqlDB says so, because silence reads as a failure") {
    // It is what tells an operator who expected a ksqlDB row that KUI is behaving as configured rather
    // than failing.
    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring.startupLog[IO](List(configOf(None)), logger) >> logger.entries.map { entries =>
        assertEquals(entries.size, 1)
        assert(clue(entries.head.message).contains("kui.clusters.<n>.ksql.url"))
        assert(clue(entries.head.message).contains("no ksqlDB client is opened"))
      }
    }
  }

  test("a startup line never carries a credential") {
    val secret = Secret("hunter2")
    val secured = settings.copy(auth = UpstreamAuthConfig.Basic("kui", secret))

    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring.startupLog[IO](List(configOf(Some(secured))), logger) >> logger.entries.map { entries =>
        val rendered = entries.map(entry => entry.message + entry.context.mkString).mkString(" ")

        assert(!clue(rendered).contains("hunter2"))
        // The mechanism is named without its secret, which is what `describe` is for.
        assert(clue(rendered).contains(UpstreamAuthConfig.Basic("kui", secret).describe))
      }
    }
  }

  test("the retry count is stated, and no ksqlDB request is retried whatever it says") {
    // `RetryPolicy.IdempotentMethods` is GET, HEAD and OPTIONS, and every ksqlDB request is a POST. The
    // number exists because `UpstreamConfig` requires one; the behaviour is what this comment and this
    // case pin, because a repeated `DROP ... DELETE TOPIC` is a second deletion.
    assertEquals(KsqlWiring.MaxRetries, 2)
    assertEquals(KsqlWiring.upstreamConfig(cluster, settings, UrlPolicy.Strict).maxRetries, 2)
  }

  test("the instrumentation scope is the one the audit line and the metrics share") {
    assertEquals(KsqlWiring.Instrumentation, "kui.ksql")
  }

  test("KsqlWiring.make allocates SSE instruments once and reuses them across stream requests") {
    loopback(answer =
      Some("[{\"header\":{\"schema\":\"`ID` STRING\"}},\n{\"finalMessage\":\"Limit Reached\"}]")
    )
      .use { ksqlServer =>
        val pushStatement = "SELECT * FROM ORDERS EMIT CHANGES;"
        val encodedQuery = java.net.URLEncoder.encode(pushStatement, StandardCharsets.UTF_8)
        val streamPath = s"/internal/v1/clusters/${cluster.value}/ksql/stream"
        val pathWithQuery = s"$streamPath?statement=$encodedQuery"

        for {
          streamMeterLookups <- Ref.of[IO, Int](0)
          telemetry = new Telemetry[IO] {
            def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
            def meter(name: String): IO[Meter[IO]] =
              IO.whenA(name == "kui.stream")(streamMeterLookups.update(_ + 1)) *>
                MeterProvider.noop[IO].get(name)
          }
          logger <- FakeStructuredLogger[IO]
          _ <- KsqlWiring
            .make[IO](
              clusters = List(loopbackCluster(cluster, loopbackSettings(ksqlServer, 5.seconds))),
              policy = UrlPolicy.Dev,
              rbac = RbacPolicy.Disabled,
              cursorKey = Some(validCursorKey),
              telemetry = telemetry,
              principals = loopbackCodec,
              logger = logger
            )
            .use { server =>
              val backend = TapirStreamStubInterpreter(
                server.interceptors,
                StreamBackendStub[IO, Fs2Streams[IO]](summon)
              )
                .whenServerEndpointsRunLogic(server.routes)
                .backend()

              def openOnce: IO[(Int, String)] =
                signedFor("GET", pathWithQuery).flatMap(principal =>
                  basicRequest
                    .get(Uri.unsafeParse(s"http://ksql$pathWithQuery"))
                    .header(KuiEndpoint.PrincipalHeader, principal.value)
                    .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
                    .send(backend)
                    .flatMap(resp =>
                      resp.body
                        .through(fs2.text.utf8.decode)
                        .compile
                        .string
                        .map(wire => (resp.code.code, wire))
                    )
                )

              for {
                atStartup <- streamMeterLookups.get
                first <- openOnce
                second <- openOnce
                afterTwoStreams <- streamMeterLookups.get
              } yield {
                assertEquals(atStartup, 1)
                assertEquals(first._1, 200, first._2)
                assertEquals(second._1, 200, second._2)
                assert(first._2.contains("event: phase"), first._2)
                assert(second._2.contains("event: phase"), second._2)
                assertEquals(afterTwoStreams, 1)
              }
            }
        } yield ()
      }
  }

  test(
    "unknown cluster reads return 404 KUI-CLUSTER-NOT-FOUND while altering requests fail closed with 403"
  ) {
    val adminRole = RoleName.unsafe("ksql-admin")
    val unknown = ClusterId.unsafe("ghost")
    val key = SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
    val codec: PrincipalCodec[IO] =
      JwsPrincipalCodec
        .make[IO](NonEmptyList.of(key), "kui-gateway")
        .getOrElse(fail("test key too short"))

    val policy = RbacPolicy(
      roles = List(
        Role(
          name = adminRole,
          clusters = Set(cluster, unknown),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.Ksql,
              None,
              Set(Action.KsqlExecute)
            )
          )
        )
      ),
      defaultRole = None
    )

    val payload = StatementRequestDto("CREATE STREAM X (ID STRING);", None)
    val payloadBytes = Printer.noSpaces.print(payload.asJson).getBytes(StandardCharsets.UTF_8)

    def sign(method: String, path: String, body: Array[Byte]): IO[SignedPrincipal] =
      IO.realTimeInstant.flatMap(now =>
        codec.sign(
          PrincipalClaims(
            subject = UserName.unsafe("alice"),
            roles = Set(adminRole),
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = KsqlApi.Id,
            requestDigest =
              if body.isEmpty then RequestDigest.ofRequestLine(method, path)
              else RequestDigests.of(method, path, body)
          )
        )
      )

    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring
        .make[IO](
          clusters = List(configOf(None)),
          policy = UrlPolicy.Dev,
          rbac = policy,
          cursorKey = Some(validCursorKey),
          telemetry = Telemetry.noop[IO],
          principals = codec,
          logger = logger
        )
        .use { server =>
          val backend = TapirStreamStubInterpreter(
            server.interceptors,
            StreamBackendStub[IO, Fs2Streams[IO]](summon)
          )
            .whenServerEndpointsRunLogic(server.routes)
            .backend()

          val objectsPath = s"/internal/v1/clusters/${unknown.value}/ksql/objects"
          val planPath = s"/internal/v1/clusters/${unknown.value}/ksql/statements/plan"
          val executePath = s"/internal/v1/clusters/${unknown.value}/ksql/statements"

          for {
            readToken <- sign("GET", objectsPath, Array.emptyByteArray)
            readRes <- basicRequest
              .get(Uri.unsafeParse(s"http://ksql$objectsPath"))
              .header(KuiEndpoint.PrincipalHeader, readToken.value)
              .response(asStringAlways)
              .send(backend)

            planToken <- sign("POST", planPath, payloadBytes)
            planRes <- basicRequest
              .post(Uri.unsafeParse(s"http://ksql$planPath"))
              .header(KuiEndpoint.PrincipalHeader, planToken.value)
              .header(HttpHeaders.Csrf, "csrf")
              .contentType("application/json")
              .body(new String(payloadBytes, StandardCharsets.UTF_8))
              .response(asStringAlways)
              .send(backend)

            execToken <- sign("POST", executePath, payloadBytes)
            execRes <- basicRequest
              .post(Uri.unsafeParse(s"http://ksql$executePath"))
              .header(KuiEndpoint.PrincipalHeader, execToken.value)
              .header(HttpHeaders.Csrf, "csrf")
              .contentType("application/json")
              .body(new String(payloadBytes, StandardCharsets.UTF_8))
              .response(asStringAlways)
              .send(backend)
          } yield {
            def codeOf(res: Response[String]): Either[io.circe.Error, String] =
              parse(res.body).flatMap(_.hcursor.get[String]("code"))

            assertEquals(readRes.code.code, 404, readRes.body)
            assertEquals(codeOf(readRes), Right("KUI-CLUSTER-NOT-FOUND"))

            assertEquals(planRes.code.code, 403, planRes.body)
            assertEquals(codeOf(planRes), Right("KUI-FORBIDDEN"))

            assertEquals(execRes.code.code, 403, execRes.body)
            assertEquals(codeOf(execRes), Right("KUI-FORBIDDEN"))
          }
        }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // One pool per server
  // -----------------------------------------------------------------------------------------------

  test("the pool each ksqlDB gets is sized by the bulkhead and the push-query cap, with a short queue") {
    // Written out rather than read back from the object, so a change to any of them has to change this.
    assertEquals(KsqlWiring.MaxPushQueriesPerServer.value, 10)
    assertEquals(KsqlWiring.MaxQueuedPerServer, 8)
    assertEquals(KsqlWiring.TransportCapacity.finite, 8)
    assertEquals(KsqlWiring.TransportCapacity.streaming, 10)
    assertEquals(KsqlWiring.TransportCapacity.queuedPerPool, 8)
    // The invariant that matters: the pool never has fewer connections than the bulkhead admits calls,
    // so a call the bulkhead let in never waits for a connection another of this server's calls holds.
    assertEquals(KsqlWiring.TransportCapacity.finite, KsqlWiring.MaxConcurrentPerServer.value)
    assertEquals(KsqlWiring.TokenTransportCapacity.finite, 2)
    assertEquals(KsqlWiring.TokenTransportCapacity.streaming, 1)
    assertEquals(KsqlWiring.TokenTransportCapacity.queuedPerPool, 2)
    assertEquals(
      KsqlWiring
        .tokenUpstreamConfig(
          cluster,
          settings,
          SafeUrl.unsafe("https://issuer.example/token"),
          UrlPolicy.Strict
        )
        .maxConcurrent
        .value,
      KsqlWiring.TokenTransportCapacity.finite
    )
  }

  test("ksqlDB servers that stop answering hold only their own connections, so a healthy one still answers") {
    // The defect: one process-wide pool of ten connections behind every cluster's ksqlDB. Two servers that
    // accepted calls and never answered — each only up to its own bulkhead of eight — held all ten between
    // them, so a healthy server's calls waited for a connection inside their own `callTimeout`, timed out,
    // and counted towards opening its own breaker for a fault that was not its own.
    val stalledIds = List(ClusterId.unsafe("stalled-a"), ClusterId.unsafe("stalled-b"))
    val healthyId = ClusterId.unsafe("healthy")
    val fill = KsqlWiring.MaxConcurrentPerServer.value
    // What the one shared pool had: `HttpTls.Capacity`'s default, which is what it was built with.
    val sharedPool = kui.http.upstream.HttpTls.Capacity().finite

    (loopback(answer = None), loopback(answer = None), loopback(answer = Some("[]"))).tupled.use {
      (stalledA, stalledB, healthy) =>
        val healthySettings = loopbackSettings(healthy, 3.seconds)
        val clusters =
          stalledIds
            .zip(List(stalledA, stalledB))
            .map((id, at) => loopbackCluster(id, loopbackSettings(at, 30.seconds))) :+
            loopbackCluster(healthyId, healthySettings)
        val healthyUpstream = KsqlWiring.upstreamConfig(healthyId, healthySettings, UrlPolicy.Dev).name
        val arrived = IO((stalledA.arrived.get, stalledB.arrived.get))

        FakeStructuredLogger[IO].flatMap { logger =>
          KsqlWiring
            .make[IO](
              clusters = clusters,
              policy = UrlPolicy.Dev,
              rbac = RbacPolicy.Disabled,
              cursorKey = Some(validCursorKey),
              telemetry = Telemetry.noop[IO],
              principals = loopbackCodec,
              logger = logger
            )
            .use { server =>
              val backend = TapirStreamStubInterpreter(
                server.interceptors,
                StreamBackendStub[IO, Fs2Streams[IO]](summon)
              )
                .whenServerEndpointsRunLogic(server.routes)
                .backend()

              def objects(cluster: ClusterId): IO[Response[String]] = {
                val at = s"/internal/v1/clusters/${cluster.value}/ksql/objects"
                signedFor("GET", at).flatMap(principal =>
                  basicRequest
                    .get(Uri.unsafeParse(s"http://ksql$at"))
                    .header(KuiEndpoint.PrincipalHeader, principal.value)
                    .response(asStringAlways)
                    .send(backend)
                )
              }

              for {
                hung <- stalledIds.flatMap(id => List.fill(fill)(objects(id))).parSequence_.start
                // The stalled servers now hold at least as many connections as the shared pool ever had.
                _ <- eventually(arrived)((a, b) => a + b >= sharedPool)
                concurrent <- List.fill(6)(objects(healthyId)).parSequence
                // Sequentially, after the burst: a breaker opened by the burst would refuse these.
                sequential <- List.fill(6)(objects(healthyId)).sequence
                _ <- hung.cancel
                entries <- logger.entries
              } yield {
                (concurrent ++ sequential)
                  .foreach(response => assertEquals(response.code.code, 200, response.body))
                assert(
                  !entries.exists(_.message == s"circuit for $healthyUpstream is now open"),
                  clue = entries.map(_.message)
                )
              }
            }
        }
    }
  }

  /** A loopback ksqlDB. With an `answer` it replies with that body; without one it accepts every request and
    * never replies until the resource is released, counting what arrived.
    */
  final private class Loopback(val url: SafeUrl, val arrived: AtomicInteger)

  private def loopback(answer: Option[String]): Resource[IO, Loopback] =
    for {
      // The executor's threads are not daemons, so it is released (after the server stops) rather than
      // leaked. A cached pool, because every stalled request holds a thread of its own.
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
              val _ = arrived.incrementAndGet()
              answer match {
                case None =>
                  val _ = release.await(60L, TimeUnit.SECONDS)
                  exchange.close()
                case Some(body) =>
                  val bytes = body.getBytes(StandardCharsets.UTF_8)
                  exchange.getResponseHeaders.add("Content-Type", "application/json")
                  exchange.sendResponseHeaders(200, bytes.length.toLong)
                  exchange.getResponseBody.write(bytes)
                  exchange.close()
              }
            }
          )
          server.start()
          server
        }
      )(server => IO.blocking(server.stop(0)))
      // Released before the server stops, so no handler is still waiting when it does.
      _ <- Resource.onFinalize(IO.delay(release.countDown()))
    } yield new Loopback(SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}"), arrived)

  private def loopbackSettings(at: Loopback, callTimeout: FiniteDuration): KsqlSettings =
    KsqlSettings(
      urls = NonEmptyList.one(at.url),
      auth = UpstreamAuthConfig.Anonymous,
      callTimeout = callTimeout,
      streamTimeout = 1.minute
    )

  private def loopbackCluster(id: ClusterId, ksql: KsqlSettings): ClusterConfig =
    configOf(Some(ksql)).copy(id = id, name = id.value)

  private val loopbackCodec: PrincipalCodec[IO] =
    JwsPrincipalCodec
      .make[IO](
        NonEmptyList.of(
          SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
        ),
        "kui-gateway"
      )
      .getOrElse(fail("test key too short"))

  private def signedFor(method: String, path: String): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap(now =>
      loopbackCodec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = Set.empty,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60L),
          audience = KsqlApi.Id,
          requestDigest = kui.http.principal.SecuredRoutes.requestDigest(method, path)
        )
      )
    )

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] =
    read
      .flatMap(value =>
        if holds(value) then IO.pure(value) else IO.sleep(10.millis) >> eventually(read)(holds)
      )
      .timeout(10.seconds)

  test("makeWithLiveReadOnly toggles readOnly dynamically and keeps unknown clusters fail-closed") {
    val ghost = ClusterId.unsafe("ghost")
    val payload = StatementRequestDto("CREATE STREAM X (ID STRING);", None)
    val payloadBytes = Printer.noSpaces.print(payload.asJson).getBytes(StandardCharsets.UTF_8)
    val planPath = s"/internal/v1/clusters/${cluster.value}/ksql/statements/plan"
    val ghostPlanPath = s"/internal/v1/clusters/${ghost.value}/ksql/statements/plan"

    def signPost(path: String): IO[SignedPrincipal] =
      IO.realTimeInstant.flatMap(now =>
        loopbackCodec.sign(
          PrincipalClaims(
            subject = UserName.unsafe("alice"),
            roles = Set.empty,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = KsqlApi.Id,
            requestDigest = RequestDigests.of("POST", path, payloadBytes)
          )
        )
      )

    for {
      live <- Ref.of[IO, Map[ClusterId, Boolean]](Map.empty)
      logger <- FakeStructuredLogger[IO]
      result <- KsqlWiring
        .makeWithLiveReadOnly[IO](
          clusters = List(configOf(None).copy(readOnly = true)),
          policy = UrlPolicy.Dev,
          rbac = RbacPolicy.Disabled,
          cursorKey = Some(validCursorKey),
          telemetry = Telemetry.noop[IO],
          principals = loopbackCodec,
          logger = logger,
          readOnlyOf = live.get.map(m => m.get)
        )
        .use { server =>
          val backend = TapirStreamStubInterpreter(
            server.interceptors,
            StreamBackendStub[IO, Fs2Streams[IO]](summon)
          )
            .whenServerEndpointsRunLogic(server.routes)
            .backend()

          def postPlan(path: String): IO[Response[String]] =
            signPost(path).flatMap(token =>
              basicRequest
                .post(Uri.unsafeParse(s"http://ksql$path"))
                .header(KuiEndpoint.PrincipalHeader, token.value)
                .header(HttpHeaders.Csrf, "csrf")
                .contentType("application/json")
                .body(new String(payloadBytes, StandardCharsets.UTF_8))
                .response(asStringAlways)
                .send(backend)
            )

          for {
            initialStaticReadOnly <- postPlan(planPath)
            _ <- live.set(Map(cluster -> false, ghost -> false))
            afterUnlock <- postPlan(planPath)
            ghostStillRefused <- postPlan(ghostPlanPath)
            _ <- live.set(Map(cluster -> true))
            afterRelock <- postPlan(planPath)
          } yield (initialStaticReadOnly, afterUnlock, ghostStillRefused, afterRelock)
        }
    } yield result match {
      case (initialStaticReadOnly, afterUnlock, ghostStillRefused, afterRelock) =>
        def codeOf(res: Response[String]): Either[io.circe.Error, String] =
          parse(res.body).flatMap(_.hcursor.get[String]("code"))

        assertEquals(initialStaticReadOnly.code.code, 403, initialStaticReadOnly.body)
        assertEquals(codeOf(initialStaticReadOnly), Right("KUI-FORBIDDEN"))

        // Live readOnly=false lifts the block so the use case runs (KUI-UNSUPPORTED because no ksqlDB is configured).
        assertNotEquals(afterUnlock.code.code, 403, afterUnlock.body)
        assertEquals(codeOf(afterUnlock), Right("KUI-UNSUPPORTED"))

        // Unknown cluster stays fail-closed even when live lookup claims readOnly=false.
        assertEquals(ghostStillRefused.code.code, 403, ghostStillRefused.body)
        assertEquals(codeOf(ghostStillRefused), Right("KUI-FORBIDDEN"))

        // Flipping back to readOnly=true blocks mutations immediately.
        assertEquals(afterRelock.code.code, 403, afterRelock.body)
        assertEquals(codeOf(afterRelock), Right("KUI-FORBIDDEN"))
    }
  }

  final private class OAuthIssuer(val url: SafeUrl, val requests: AtomicInteger)

  private def oauthIssuer(expiresInSeconds: Int): Resource[IO, OAuthIssuer] =
    for {
      pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
        IO.blocking(pool.shutdownNow()).void
      )
      requests <- Resource.eval(IO.delay(new AtomicInteger(0)))
      server <- Resource.make(
        IO.blocking {
          val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          running.setExecutor(pool)
          running.createContext(
            "/",
            (exchange: HttpExchange) => {
              val _ = exchange.getRequestBody.readAllBytes()
              val path = exchange.getRequestURI.getPath
              if path != "/oauth/token" then {
                val msg = s"unexpected path $path".getBytes(StandardCharsets.UTF_8)
                exchange.sendResponseHeaders(404, msg.length.toLong)
                exchange.getResponseBody.write(msg)
              } else {
                val n = requests.incrementAndGet()
                val body = s"""{"access_token":"tok-$n","expires_in":$expiresInSeconds}"""
                  .getBytes(StandardCharsets.UTF_8)
                exchange.getResponseHeaders.add("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, body.length.toLong)
                exchange.getResponseBody.write(body)
              }
              exchange.close()
            }
          )
          running.start()
          running
        }
      )(running => IO.blocking(running.stop(0)))
    } yield new OAuthIssuer(
      SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/oauth/token"),
      requests
    )

  test("OAuth token refreshes use a dedicated pool and are not starved when all ksqlDB slots are stalled") {
    val oauthId = ClusterId.unsafe("oauth-stalled")
    (loopback(answer = None), oauthIssuer(expiresInSeconds = 1)).tupled.use { (stalled, tokenServer) =>
      val oauthSettings = KsqlSettings(
        urls = NonEmptyList.one(stalled.url),
        auth = UpstreamAuthConfig.OAuth(tokenServer.url, "kui", Secret("s3cret"), None),
        callTimeout = 30.seconds,
        streamTimeout = 1.minute
      )
      FakeStructuredLogger[IO].flatMap { logger =>
        KsqlWiring
          .make[IO](
            clusters = List(loopbackCluster(oauthId, oauthSettings)),
            policy = UrlPolicy.Dev,
            rbac = RbacPolicy.Disabled,
            cursorKey = Some(validCursorKey),
            telemetry = Telemetry.noop[IO],
            principals = loopbackCodec,
            logger = logger
          )
          .use { server =>
            val backend = TapirStreamStubInterpreter(
              server.interceptors,
              StreamBackendStub[IO, Fs2Streams[IO]](summon)
            )
              .whenServerEndpointsRunLogic(server.routes)
              .backend()

            def objects: IO[Response[String]] = {
              val at = s"/internal/v1/clusters/${oauthId.value}/ksql/objects"
              signedFor("GET", at).flatMap(principal =>
                basicRequest
                  .get(Uri.unsafeParse(s"http://ksql$at"))
                  .header(KuiEndpoint.PrincipalHeader, principal.value)
                  .response(asStringAlways)
                  .send(backend)
              )
            }

            for {
              stalledCalls <- List
                .fill(KsqlWiring.TransportCapacity.finite)(objects)
                .traverse(_.start)
              _ <- eventually(IO(stalled.arrived.get()))(_ >= KsqlWiring.TransportCapacity.finite)
              _ = assertEquals(tokenServer.requests.get(), 1)
              _ <- IO.sleep(700.millis)
              refreshingCall <- objects.start
              tokenCount <- eventually(IO(tokenServer.requests.get()))(_ >= 2)
              _ <- refreshingCall.cancel
              _ <- stalledCalls.traverse_(_.cancel)
            } yield assert(tokenCount >= 2, s"expected OAuth refresh on dedicated pool, got $tokenCount")
          }
      }
    }
  }

  test("KsqlWiring propagates settings.callTimeout to OAuth token requests instead of truncating to 5s") {
    val oauthId = ClusterId.unsafe("oauth-timeout")
    (loopback(answer = Some("[]")), loopback(answer = None)).tupled.use { (serving, stalledIssuer) =>
      val shortTimeout = 400.millis
      val oauthSettings = KsqlSettings(
        urls = NonEmptyList.one(serving.url),
        auth = UpstreamAuthConfig.OAuth(stalledIssuer.url, "kui", Secret("s3cret"), None),
        callTimeout = shortTimeout,
        streamTimeout = 1.minute
      )
      FakeStructuredLogger[IO].flatMap { logger =>
        KsqlWiring
          .make[IO](
            clusters = List(loopbackCluster(oauthId, oauthSettings)),
            policy = UrlPolicy.Dev,
            rbac = RbacPolicy.Disabled,
            cursorKey = Some(validCursorKey),
            telemetry = Telemetry.noop[IO],
            principals = loopbackCodec,
            logger = logger
          )
          .use { server =>
            val backend = TapirStreamStubInterpreter(
              server.interceptors,
              StreamBackendStub[IO, Fs2Streams[IO]](summon)
            )
              .whenServerEndpointsRunLogic(server.routes)
              .backend()
            val at = s"/internal/v1/clusters/${oauthId.value}/ksql/objects"

            for {
              started <- IO.monotonic
              response <- signedFor("GET", at)
                .flatMap(principal =>
                  basicRequest
                    .get(Uri.unsafeParse(s"http://ksql$at"))
                    .header(KuiEndpoint.PrincipalHeader, principal.value)
                    .response(asStringAlways)
                    .send(backend)
                )
                .timeout(3.seconds)
              elapsed <- IO.monotonic.map(_ - started)
            } yield {
              assertEquals(response.code.code, 200, response.body)
              val objectsCursor = parse(response.body)
                .fold(failure => fail(s"not JSON: ${failure.message} in ${response.body}"), identity)
                .hcursor
                .downField("objects")
              assertEquals(objectsCursor.get[String]("status"), Right("unavailable"), response.body)
              val reason =
                objectsCursor.get[String]("reason").getOrElse(fail(s"missing reason: ${response.body}"))
              assert(
                reason == "UPSTREAM_TIMEOUT" || reason == "UPSTREAM_UNAVAILABLE",
                s"expected timeout or upstream unavailable reason, got $reason in ${response.body}"
              )
              val message =
                objectsCursor.get[String]("message").getOrElse(fail(s"missing message: ${response.body}"))
              assert(message.trim.nonEmpty, s"expected non-empty error message in ${response.body}")
              assert(!response.body.contains("s3cret"), s"OAuth secret leaked in ${response.body}")
              assert(
                !response.body.contains(stalledIssuer.url.value),
                s"issuer URL leaked in ${response.body}"
              )
              assert(elapsed < 2.seconds, s"OAuth call took $elapsed instead of honoring $shortTimeout")
              assert(stalledIssuer.arrived.get() >= 1)
            }
          }
      }
    }
  }

  test("liveClusterSource resolves profile and client atomically under concurrent cluster removal") {
    val stubClient: KsqlClient[IO] = new KsqlClient[IO] {
      def objects: IO[Either[KuiError, KsqlObjects]] = IO.pure(Right(KsqlObjects.empty))
      def execute(statement: KsqlStatement): IO[Either[KuiError, StatementOutcome]] =
        IO.pure(Right(StatementOutcome.Status("ok", None)))
      def rows(statement: KsqlStatement): Stream[IO, Either[KuiError, QueryFrame]] = Stream.empty
    }
    val underlying = new ConfiguredKsqlSource[IO](List(configOf(Some(settings))), Map(cluster -> stubClient))
    val alice = Principal(UserName.unsafe("alice"), Set.empty, PrincipalKind.Session)
    val tokens = KsqlPlanToken.make[IO](Secret(Array.fill[Byte](32)(9)))

    // Present on read 1, Removed from read 2 onward. A split two-step `profileOf` + `client` lookup
    // would observe Right(profile) then None(client) and return InvalidState instead of 404.
    def runCase[A](
        op: KsqlUseCases[IO] => IO[Either[KuiError, A]]
    ): IO[(Either[KuiError, A], Either[KuiError, A], Int)] =
      for {
        reads <- Ref.of[IO, Int](0)
        logger <- FakeStructuredLogger[IO]
        live = KsqlWiring.liveClusterSource[IO](
          underlying,
          reads.getAndUpdate(_ + 1).map {
            case 0 => (_: ClusterId) => LiveClusterState.Present(readOnly = false)
            case _ => (_: ClusterId) => LiveClusterState.Removed
          }
        )
        guard = MutationGuard.make[IO](live, KsqlStatementSink.noop[IO], logger)
        useCases = KsqlUseCases.make[IO](live, tokens, guard)
        first <- op(useCases)
        second <- op(useCases)
        totalReads <- reads.get
      } yield (first, second, totalReads)

    for {
      objectsCase <- runCase(_.objects(alice, cluster))
      planCase <- runCase(_.plan(alice, cluster, "CREATE STREAM S (ID STRING);"))
      execCase <- runCase(_.execute(alice, cluster, "CREATE STREAM S (ID STRING);", None))
      streamCase <- runCase(_.stream(alice, cluster, "SELECT * FROM S EMIT CHANGES;"))
    } yield List(objectsCase, planCase, execCase, streamCase).foreach { case (first, second, totalReads) =>
      assert(first.isRight, s"expected first atomic resolve to succeed, got $first")
      assertEquals(second.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(totalReads, 2, "each resolve must read live cluster state exactly once")
    }
  }
}
