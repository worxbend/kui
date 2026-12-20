package kui.schema.app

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
import io.circe.Printer
import io.circe.parser.parse
import io.circe.syntax.*
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.config.{
  ClusterConfig,
  LiveClusterState,
  RegistryAuthConfig,
  SafeUrl,
  SchemaRegistrySettings,
  UrlPolicy
}
import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, RoleName, SchemaId, Secret, Subject, UserName}
import kui.observability.Telemetry
import kui.schema.api.SchemaApi
import kui.schema.application.*
import kui.schema.contract.dto.SetCompatibilityRequest
import kui.schema.contract.dto.SetCompatibilityRequest.given
import kui.schema.domain.*
import kui.schema.infrastructure.ConfiguredClusterRegistries
import kui.security.*
import kui.security.audit.AuditSink
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The two numbers that decide how hard this service is allowed to push a Schema Registry.
  *
  * `services/schema/app` had a test module in `build.mill` and no test source at all until wave 5, so every
  * constant in the composition root could be changed with the whole service green. These two are the ones
  * with a consequence outside KUI: a Schema Registry is a single-writer JVM in front of a Kafka topic, not a
  * scalable cluster, and it is routinely the slowest component of a deployment. Sixteen concurrent requests
  * is more than any screen can generate and few enough that KUI cannot be the reason a registry falls over;
  * raising it is how KUI becomes that reason, and nothing else in this repository would notice.
  *
  * The numbers are written out rather than read from the object under test, for the reason
  * `SchemaRegistrationSuite` gives about the document size bound: a case that reads the constant it is
  * checking passes at every value of it.
  */
final class SchemaWiringSuite extends KuiIOSuite {

  test("one registry is asked for at most sixteen things at once") {
    assertEquals(
      SchemaWiring.MaxConcurrentPerRegistry.value,
      16,
      "the bulkhead in front of a single-writer registry moved without an ADR saying why"
    )
    // The subject list's fan-out is half of it, and deliberately not equal: the bulkhead is the limit for
    // everything KUI sends one registry, so a single list page that filled it would queue every other
    // screen's request behind itself. This is the one place in the build that can see both numbers.
    assertEquals(
      kui.schema.application.SubjectListUseCase.MaxConcurrentRows * 2,
      SchemaWiring.MaxConcurrentPerRegistry.value
    )
  }

  test("the bulkhead this service pins is the one the registry's upstream is built with") {
    // The case above asserts the number; nothing asserted that the number reaches anything. Replacing
    // `maxConcurrent = MaxConcurrentPerRegistry` with `PositiveInt.unsafe(512)` inside `upstreamConfig`
    // left all 154 cases of this service green, so the cap in front of a single-writer registry was a
    // constant with no consumer — which is the shape this suite was written to close for `MaxRetries`
    // and left open beside it.
    val registry = SchemaWiring.upstreamConfig(cluster, oauthSettings, UrlPolicy.Dev)
    val token = SchemaWiring.tokenUpstreamConfig(cluster, oauthSettings, issuer, UrlPolicy.Dev)

    assertEquals(registry.maxConcurrent.value, 16)
    // The token endpoint has its own dedicated small pool and matching bulkhead so stalled registry calls
    // never starve token refreshes.
    assertEquals(token.maxConcurrent.value, SchemaWiring.TokenTransportCapacity.finite)
    assertEquals(SchemaWiring.TokenTransportCapacity.finite, 2)
    assertEquals(SchemaWiring.TokenTransportCapacity.streaming, 1)
    assertEquals(SchemaWiring.TokenTransportCapacity.queuedPerPool, 2)
  }

  test("a refused connection is retried, because everything this service sends is idempotent") {
    // Setting a level to BACKWARD twice leaves it BACKWARD, and registering the same schema under the
    // same subject twice is idempotent by the registry's own definition — the second call answers the id
    // and version the first produced. So a retry can never apply something twice, and dropping it to
    // zero turns one refused connection during a rolling restart into a failed screen.
    assertEquals(SchemaWiring.MaxRetries, 2)
  }

  test("the token endpoint is its own upstream, and a registry address is never on it") {
    // The rule the file argues for at length: the registry's client fails over between the registry's
    // addresses, so a token request routed through it because the issuer was briefly slow would be a
    // client secret posted to a Schema Registry. Aimed at `settings.urls` instead, every case in this
    // service stayed green — which is what this one exists to stop.
    val settings = oauthSettings

    val token = SchemaWiring.tokenUpstreamConfig(cluster, settings, issuer, UrlPolicy.Dev)
    val registry = SchemaWiring.upstreamConfig(cluster, settings, UrlPolicy.Dev)

    assertEquals(token.urls.toList.map(_.value), List(issuer.value))
    // Stated as a set difference rather than as "the first URL is the issuer": a failover list whose
    // *second* entry is the registry sends the secret there on the first slow issuer, and a head-only
    // assertion would not see it.
    assertEquals(
      token.urls.toList.map(_.value).toSet.intersect(settings.urls.toList.map(_.value).toSet),
      Set.empty[String]
    )
    assertNotEquals(token.name, registry.name)
    assertEquals(registry.urls.toList.map(_.value), settings.urls.toList.map(_.value))
  }

  test("a token request is retried at most once, and a registry read twice") {
    // Both numbers in one place, because the reason they differ is the point: everything sent to the
    // registry is idempotent, and a token POST is only *nearly* so — a duplicate costs a spare token.
    val token = SchemaWiring.tokenUpstreamConfig(cluster, oauthSettings, issuer, UrlPolicy.Dev)

    assertEquals(token.maxRetries, 1)
    assertEquals(SchemaWiring.upstreamConfig(cluster, oauthSettings, UrlPolicy.Dev).maxRetries, 2)
  }

  test("a deployment that configures no registry says so at startup") {
    // "The 'no registry configured' line matters as much as the others" is this method's own docstring,
    // and it was true of nothing: the line could be deleted with 141 of 141 green. It is the sentence
    // that tells an operator who expected a Schemas tab that KUI is behaving as configured rather than
    // failing, and after the fact it is unanswerable unless the process said it.
    val logger = FakeStructuredLogger[IO]

    logger
      .flatMap(fake => SchemaWiring.startupLog[IO](List(bare), fake) *> fake.entries.map(fake -> _))
      .map { (_, entries) =>
        assertEquals(entries.map(_.level), List("info"))
        val line = entries.head.message
        assert(line.contains("schemaRegistry.url"), line)
        assert(line.contains("not configured"), line)
      }
  }

  test("a deployment with a registry logs which address that cluster reads, and not its secret") {
    val logger = FakeStructuredLogger[IO]

    logger
      .flatMap(fake => SchemaWiring.startupLog[IO](List(bare, configured), fake) *> fake.entries)
      .map { entries =>
        // One line per *configured* cluster and none for the bare one: the two branches are exclusive,
        // so a deployment that has any registry at all never prints the "none" sentence.
        assertEquals(entries.size, 1)
        val entry = entries.head
        assertEquals(entry.context.get("cluster.id"), Some("with-registry"))
        assertEquals(entry.context.get("schemaRegistry.urls"), Some("http://registry:8081"))
        assertEquals(entry.context.get("schemaRegistry.auth"), Some(oauthSettings.auth.describe))
        assert(!entry.message.contains("s3cr3t"), entry.message)
        assert(!entry.context.values.exists(_.contains("s3cr3t")), entry.context.toString)
      }
  }

  test("the service and its instrumentation are named the same thing everywhere") {
    // `service.name` on every log line, span and metric, and the scope the meter is registered under. A
    // dashboard that filters on one and a log search that filters on the other have to agree.
    assertEquals(SchemaWiring.Instrumentation, "kui.schema")
    assertEquals(kui.schema.api.SchemaApi.ServiceName, "kui-schema")
    assertEquals(kui.schema.api.SchemaApi.Id.value, "schema")
  }

  // -----------------------------------------------------------------------------------------------

  private val cluster: ClusterId = ClusterId.unsafe("with-registry")

  private val issuer: SafeUrl = SafeUrl.unsafe("http://issuer.internal:9000/oauth/token")

  private def oauthSettings: SchemaRegistrySettings =
    SchemaRegistrySettings(
      urls = NonEmptyList.of(
        SafeUrl.unsafe("http://registry:8081"),
        SafeUrl.unsafe("http://registry-2:8081")
      ),
      auth = RegistryAuthConfig.OAuth(issuer, "kui", Secret("s3cr3t"), None)
    )

  private def clusterConfig(id: String, registry: Option[SchemaRegistrySettings]): ClusterConfig =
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

  private def bare: ClusterConfig = clusterConfig("bare", None)

  private def configured: ClusterConfig =
    clusterConfig(
      "with-registry",
      Some(
        SchemaRegistrySettings(
          urls = NonEmptyList.one(SafeUrl.unsafe("http://registry:8081")),
          auth = oauthSettings.auth
        )
      )
    )

  test(
    "SchemaWiring enforces RBAC at the service boundary and fails closed to read-only for unknown clusters"
  ) {
    val viewerRole = RoleName.unsafe("schema-viewer")
    val adminRole = RoleName.unsafe("schema-admin")
    val key = SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
    val codec: PrincipalCodec[IO] =
      JwsPrincipalCodec
        .make[IO](NonEmptyList.of(key), "kui-gateway")
        .getOrElse(fail("test key too short"))

    val policy = RbacPolicy(
      roles = List(
        Role(
          name = viewerRole,
          clusters = Set(bare.id),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.Schema,
              Some(ResourcePattern.compile("^orders-.*").getOrElse(fail("pattern did not compile"))),
              Set(Action.SchemaView)
            )
          )
        ),
        Role(
          name = adminRole,
          clusters = Set(bare.id, ClusterId.unsafe("ghost")),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.Schema,
              Some(ResourcePattern.Everything),
              Set(Action.SchemaModifyGlobalCompatibility, Action.SchemaEdit, Action.SchemaView)
            )
          )
        )
      ),
      defaultRole = None
    )

    val payload = SetCompatibilityRequest("NONE")
    val payloadBytes = Printer.noSpaces.print(payload.asJson).getBytes(StandardCharsets.UTF_8)

    def sign(method: String, path: String, body: Array[Byte], roles: Set[RoleName]): IO[SignedPrincipal] =
      IO.realTimeInstant.flatMap(now =>
        codec.sign(
          PrincipalClaims(
            subject = UserName.unsafe("alice"),
            roles = roles,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = SchemaApi.Id,
            requestDigest =
              if body.isEmpty then RequestDigest.ofRequestLine(method, path)
              else RequestDigests.of(method, path, body)
          )
        )
      )

    FakeStructuredLogger[IO].flatMap { logger =>
      SchemaWiring.make[IO](List(bare), UrlPolicy.Dev, policy, Telemetry.noop[IO], codec, logger).use {
        server =>
          val backend = TapirStubInterpreter(server.interceptors, BackendStub[IO](summon))
            .whenServerEndpointsRunLogic(server.routes)
            .backend()

          val hiddenVersionsPath =
            s"/internal/v1/clusters/${bare.id.value}/schemas/subjects/payments-value/versions"
          val allowedVersionsPath =
            s"/internal/v1/clusters/${bare.id.value}/schemas/subjects/orders-value/versions"
          val globalPutPath = s"/internal/v1/clusters/${bare.id.value}/schemas/compatibility"
          val unknownClusterPutPath = "/internal/v1/clusters/ghost/schemas/compatibility"

          for {
            deniedReadToken <- sign("GET", hiddenVersionsPath, Array.emptyByteArray, Set(viewerRole))
            deniedRead <- basicRequest
              .get(Uri.unsafeParse(s"http://schema$hiddenVersionsPath"))
              .header(KuiEndpoint.PrincipalHeader, deniedReadToken.value)
              .response(asStringAlways)
              .send(backend)

            allowedReadToken <- sign("GET", allowedVersionsPath, Array.emptyByteArray, Set(viewerRole))
            allowedRead <- basicRequest
              .get(Uri.unsafeParse(s"http://schema$allowedVersionsPath"))
              .header(KuiEndpoint.PrincipalHeader, allowedReadToken.value)
              .response(asStringAlways)
              .send(backend)

            deniedWriteToken <- sign("PUT", globalPutPath, payloadBytes, Set(viewerRole))
            deniedWrite <- basicRequest
              .put(Uri.unsafeParse(s"http://schema$globalPutPath"))
              .header(KuiEndpoint.PrincipalHeader, deniedWriteToken.value)
              .header(HttpHeaders.Csrf, "csrf")
              .contentType("application/json")
              .body(new String(payloadBytes, StandardCharsets.UTF_8))
              .response(asStringAlways)
              .send(backend)

            unknownWriteToken <- sign("PUT", unknownClusterPutPath, payloadBytes, Set(adminRole))
            unknownWrite <- basicRequest
              .put(Uri.unsafeParse(s"http://schema$unknownClusterPutPath"))
              .header(KuiEndpoint.PrincipalHeader, unknownWriteToken.value)
              .header(HttpHeaders.Csrf, "csrf")
              .contentType("application/json")
              .body(new String(payloadBytes, StandardCharsets.UTF_8))
              .response(asStringAlways)
              .send(backend)
          } yield {
            def codeOf(res: Response[String]): Either[io.circe.Error, String] =
              parse(res.body).flatMap(_.hcursor.get[String]("code"))

            assertEquals(deniedRead.code.code, 403, deniedRead.body)
            assertEquals(codeOf(deniedRead), Right("KUI-FORBIDDEN"))

            // Allowed by RBAC, so it reaches the use case (which returns KUI-UNSUPPORTED because `bare` has no registry).
            assertNotEquals(allowedRead.code.code, 403, allowedRead.body)
            assertEquals(codeOf(allowedRead), Right("KUI-UNSUPPORTED"))

            assertEquals(deniedWrite.code.code, 403, deniedWrite.body)
            assertEquals(codeOf(deniedWrite), Right("KUI-FORBIDDEN"))

            // Unknown cluster fails closed to read-only at the RBAC guard, so even adminRole is refused with 403.
            assertEquals(unknownWrite.code.code, 403, unknownWrite.body)
            assertEquals(codeOf(unknownWrite), Right("KUI-FORBIDDEN"))
          }
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // One pool per registry
  // -----------------------------------------------------------------------------------------------

  test("the pool each registry gets has exactly as many connections as its bulkhead admits calls") {
    // Written out rather than read back from the object, so a change to any of them has to change this.
    assertEquals(SchemaWiring.TransportCapacity.finite, 16)
    assertEquals(SchemaWiring.TransportCapacity.streaming, 1)
    assertEquals(SchemaWiring.TransportCapacity.queuedPerPool, 4)
    assertEquals(SchemaWiring.MaxQueuedPerRegistry, 4)
    // The invariant: a call the bulkhead admitted never waits for a connection. The process-wide pool this
    // replaced had ten, fewer than one registry's bulkhead of sixteen.
    assertEquals(SchemaWiring.TransportCapacity.finite, SchemaWiring.MaxConcurrentPerRegistry.value)
  }

  test("a registry that stops answering holds only its own connections, so another registry still answers") {
    // The defect: one process-wide pool of ten connections behind every cluster's registry. A registry
    // that accepted calls and never answered held all ten, so a healthy registry's calls waited for a
    // connection inside their own `callTimeout`, timed out, and counted towards opening its own breaker.
    val stalledId = ClusterId.unsafe("stalled")
    val healthyId = ClusterId.unsafe("healthy")
    // What the one shared pool had: `HttpTls.Capacity`'s default, which is what it was built with.
    val sharedPool = kui.http.upstream.HttpTls.Capacity().finite

    (loopback(answer = None), loopback(answer = Some("""{"compatibilityLevel":"BACKWARD"}"""))).tupled.use {
      (stalled, healthy) =>
        val healthySettings = loopbackSettings(healthy, 3.seconds)
        val clusters = List(
          clusterConfig(stalledId.value, Some(loopbackSettings(stalled, 30.seconds))),
          clusterConfig(healthyId.value, Some(healthySettings))
        )
        val healthyUpstream = SchemaWiring.upstreamConfig(healthyId, healthySettings, UrlPolicy.Dev).name

        FakeStructuredLogger[IO].flatMap { logger =>
          SchemaWiring
            .make[IO](clusters, UrlPolicy.Dev, RbacPolicy.Disabled, Telemetry.noop[IO], loopbackCodec, logger)
            .use { server =>
              val backend = TapirStubInterpreter(server.interceptors, BackendStub[IO](summon))
                .whenServerEndpointsRunLogic(server.routes)
                .backend()

              def compatibility(cluster: ClusterId): IO[Response[String]] = {
                val at = s"/internal/v1/clusters/${cluster.value}/schemas/compatibility"
                signedFor("GET", at).flatMap(principal =>
                  basicRequest
                    .get(Uri.unsafeParse(s"http://schema$at"))
                    .header(KuiEndpoint.PrincipalHeader, principal.value)
                    .response(asStringAlways)
                    .send(backend)
                )
              }

              for {
                // More than the shared pool had and fewer than the bulkhead admits.
                hung <- List.fill(sharedPool + 2)(compatibility(stalledId)).parSequence_.start
                _ <- eventually(IO(stalled.arrived.get))(_ >= sharedPool)
                concurrent <- List.fill(4)(compatibility(healthyId)).parSequence
                // Sequentially, after the burst: a breaker opened by the burst would refuse these.
                sequential <- List.fill(6)(compatibility(healthyId)).sequence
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

  /** A loopback registry. With an `answer` it replies with that body; without one it accepts every request
    * and never replies until the resource is released, counting what arrived.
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
                  exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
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

  private def loopbackSettings(at: Loopback, callTimeout: FiniteDuration): SchemaRegistrySettings =
    SchemaRegistrySettings(
      urls = NonEmptyList.one(at.url),
      auth = RegistryAuthConfig.Anonymous,
      callTimeout = callTimeout
    )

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
          audience = SchemaApi.Id,
          requestDigest = RequestDigest.ofRequestLine(method, path)
        )
      )
    )

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] =
    read
      .flatMap(value =>
        if holds(value) then IO.pure(value) else IO.sleep(10.millis) >> eventually(read)(holds)
      )
      .timeout(10.seconds)

  test("makeWithLiveReadOnly toggles cluster readOnly dynamically and keeps unknown clusters fail-closed") {
    val liveId = bare.id
    val ghostId = ClusterId.unsafe("ghost")
    val payload = SetCompatibilityRequest("NONE")
    val payloadBytes = Printer.noSpaces.print(payload.asJson).getBytes(StandardCharsets.UTF_8)
    val putPath = s"/internal/v1/clusters/${liveId.value}/schemas/compatibility"
    val ghostPutPath = s"/internal/v1/clusters/${ghostId.value}/schemas/compatibility"

    def signPut(path: String): IO[SignedPrincipal] =
      IO.realTimeInstant.flatMap(now =>
        loopbackCodec.sign(
          PrincipalClaims(
            subject = UserName.unsafe("alice"),
            roles = Set.empty,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = SchemaApi.Id,
            requestDigest = RequestDigests.of("PUT", path, payloadBytes)
          )
        )
      )

    for {
      live <- Ref.of[IO, Map[ClusterId, Boolean]](Map.empty)
      logger <- FakeStructuredLogger[IO]
      result <- SchemaWiring
        .makeWithLiveReadOnly[IO](
          clusters = List(bare.copy(readOnly = true)),
          policy = UrlPolicy.Dev,
          rbac = RbacPolicy.Disabled,
          telemetry = Telemetry.noop[IO],
          principals = loopbackCodec,
          logger = logger,
          readOnlyOf = live.get.map(m => m.get)
        )
        .use { server =>
          val backend = TapirStubInterpreter(server.interceptors, BackendStub[IO](summon))
            .whenServerEndpointsRunLogic(server.routes)
            .backend()

          def putCompatibility(path: String): IO[Response[String]] =
            signPut(path).flatMap(token =>
              basicRequest
                .put(Uri.unsafeParse(s"http://schema$path"))
                .header(KuiEndpoint.PrincipalHeader, token.value)
                .header(HttpHeaders.Csrf, "csrf")
                .contentType("application/json")
                .body(new String(payloadBytes, StandardCharsets.UTF_8))
                .response(asStringAlways)
                .send(backend)
            )

          for {
            initialStaticReadOnly <- putCompatibility(putPath)
            _ <- live.set(Map(liveId -> false, ghostId -> false))
            afterUnlock <- putCompatibility(putPath)
            ghostStillRefused <- putCompatibility(ghostPutPath)
            _ <- live.set(Map(liveId -> true))
            afterRelock <- putCompatibility(putPath)
          } yield (initialStaticReadOnly, afterUnlock, ghostStillRefused, afterRelock)
        }
    } yield result match {
      case (initialStaticReadOnly, afterUnlock, ghostStillRefused, afterRelock) =>
        def codeOf(res: Response[String]): Either[io.circe.Error, String] =
          parse(res.body).flatMap(_.hcursor.get[String]("code"))

        assertEquals(initialStaticReadOnly.code.code, 403, initialStaticReadOnly.body)
        assertEquals(codeOf(initialStaticReadOnly), Right("KUI-FORBIDDEN"))

        // Live readOnly=false lifts the block so the use case runs (KUI-UNSUPPORTED because bare has no registry).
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

  test("OAuth token refreshes use a dedicated pool and are not starved when all registry slots are stalled") {
    val oauthId = ClusterId.unsafe("oauth-stalled")
    (loopback(answer = None), oauthIssuer(expiresInSeconds = 1)).tupled.use { (stalled, tokenServer) =>
      val settings = SchemaRegistrySettings(
        urls = NonEmptyList.one(stalled.url),
        auth = RegistryAuthConfig.OAuth(tokenServer.url, "kui", Secret("s3cret"), None),
        callTimeout = 30.seconds
      )
      FakeStructuredLogger[IO].flatMap { logger =>
        SchemaWiring
          .make[IO](
            List(clusterConfig(oauthId.value, Some(settings))),
            UrlPolicy.Dev,
            RbacPolicy.Disabled,
            Telemetry.noop[IO],
            loopbackCodec,
            logger
          )
          .use { server =>
            val backend = TapirStubInterpreter(server.interceptors, BackendStub[IO](summon))
              .whenServerEndpointsRunLogic(server.routes)
              .backend()

            def compatibility: IO[Response[String]] = {
              val at = s"/internal/v1/clusters/${oauthId.value}/schemas/compatibility"
              signedFor("GET", at).flatMap(principal =>
                basicRequest
                  .get(Uri.unsafeParse(s"http://schema$at"))
                  .header(KuiEndpoint.PrincipalHeader, principal.value)
                  .response(asStringAlways)
                  .send(backend)
              )
            }

            for {
              stalledCalls <- List
                .fill(SchemaWiring.TransportCapacity.finite)(compatibility)
                .traverse(_.start)
              _ <- eventually(IO(stalled.arrived.get()))(_ >= SchemaWiring.TransportCapacity.finite)
              _ = assertEquals(tokenServer.requests.get(), 1)
              _ <- IO.sleep(700.millis)
              refreshingCall <- compatibility.start
              tokenCount <- eventually(IO(tokenServer.requests.get()))(_ >= 2)
              _ <- refreshingCall.cancel
              _ <- stalledCalls.traverse_(_.cancel)
            } yield assert(tokenCount >= 2, s"expected OAuth refresh on dedicated pool, got $tokenCount")
          }
      }
    }
  }

  test("SchemaWiring propagates settings.callTimeout to OAuth token requests instead of truncating to 5s") {
    val oauthId = ClusterId.unsafe("oauth-timeout")
    (loopback(answer = Some("""{"compatibilityLevel":"BACKWARD"}""")), loopback(answer = None)).tupled.use {
      (serving, stalledIssuer) =>
        val shortTimeout = 400.millis
        val settings = SchemaRegistrySettings(
          urls = NonEmptyList.one(serving.url),
          auth = RegistryAuthConfig.OAuth(stalledIssuer.url, "kui", Secret("s3cret"), None),
          callTimeout = shortTimeout
        )
        FakeStructuredLogger[IO].flatMap { logger =>
          SchemaWiring
            .make[IO](
              List(clusterConfig(oauthId.value, Some(settings))),
              UrlPolicy.Dev,
              RbacPolicy.Disabled,
              Telemetry.noop[IO],
              loopbackCodec,
              logger
            )
            .use { server =>
              val backend = TapirStubInterpreter(server.interceptors, BackendStub[IO](summon))
                .whenServerEndpointsRunLogic(server.routes)
                .backend()
              val at = s"/internal/v1/clusters/${oauthId.value}/schemas/compatibility"

              for {
                started <- IO.monotonic
                response <- signedFor("GET", at)
                  .flatMap(principal =>
                    basicRequest
                      .get(Uri.unsafeParse(s"http://schema$at"))
                      .header(KuiEndpoint.PrincipalHeader, principal.value)
                      .response(asStringAlways)
                      .send(backend)
                  )
                  .timeout(3.seconds)
                elapsed <- IO.monotonic.map(_ - started)
              } yield {
                assertEquals(response.code.code, 503, response.body)
                assert(response.body.contains("KUI-UPSTREAM-UNAVAILABLE"), response.body)
                assert(response.body.contains("schema-registry-oauth"), response.body)
                assert(elapsed < 2.seconds, s"OAuth call took $elapsed instead of honoring $shortTimeout")
                assert(stalledIssuer.arrived.get() >= 1)
              }
            }
        }
    }
  }

  test("liveClusterRegistries resolves profile and port atomically under concurrent cluster removal") {
    val stubPort: SchemaRegistryPort[IO] = new SchemaRegistryPort[IO] {
      def subjects: IO[Either[KuiError, List[Subject]]] = IO.pure(Right(Nil))
      def summary(subject: Subject): IO[Either[KuiError, Option[SubjectSummary]]] = IO.pure(Right(None))
      def versions(subject: Subject): IO[Either[KuiError, Option[List[SchemaVersion]]]] =
        IO.pure(Right(Some(List(SchemaVersion.unsafe(1)))))
      def schema(subject: Subject, version: VersionSelector): IO[Either[KuiError, Option[RegisteredSchema]]] =
        IO.pure(Right(None))
      def globalCompatibility: IO[Either[KuiError, CompatibilityLevel]] =
        IO.pure(Right(CompatibilityLevel.Backward))
      def subjectCompatibility(subject: Subject): IO[Either[KuiError, Option[CompatibilityLevel]]] =
        IO.pure(Right(None))
      def setGlobalCompatibility(level: CompatibilityLevel): IO[Either[KuiError, Unit]] = IO.pure(Right(()))
      def setSubjectCompatibility(subject: Subject, level: CompatibilityLevel): IO[Either[KuiError, Unit]] =
        IO.pure(Right(()))
      def checkCompatibility(
          subject: Subject,
          version: VersionSelector,
          proposed: ProposedSchema
      ): IO[Either[KuiError, Option[CompatibilityVerdict]]] =
        IO.pure(Right(Some(CompatibilityVerdict(compatible = true, messages = Nil))))
      def register(subject: Subject, proposed: ProposedSchema): IO[Either[KuiError, RegisteredVersion]] =
        IO.pure(Right(RegisteredVersion(subject, SchemaId.unsafe(1), Some(SchemaVersion.unsafe(1)))))
    }

    val underlying = new ConfiguredClusterRegistries[IO](
      ConfiguredClusterRegistries.profilesOf(List(configured)),
      Map(configured.id -> stubPort)
    )
    val subject = Subject.unsafe("orders-value")
    val proposed = ProposedSchema(SchemaFormat.Avro, """{"type":"string"}""", Nil)
    val alice = Principal(UserName.unsafe("alice"), Set.empty, PrincipalKind.Session)

    // Each case creates a live state that is Present on read 1 and Removed from read 2 onward.
    // A split two-step `profile` + `registry` lookup would misclassify as 501 KUI-UNSUPPORTED.
    def runCase[A](
        op: (ClusterRegistries[IO], FakeStructuredLogger[IO]) => IO[Either[KuiError, A]]
    ): IO[(Either[KuiError, A], Either[KuiError, A], Int)] =
      for {
        reads <- Ref.of[IO, Int](0)
        logger <- FakeStructuredLogger[IO]
        live = SchemaWiring.liveClusterRegistries[IO](
          underlying,
          reads.getAndUpdate(_ + 1).map {
            case 0 => (_: ClusterId) => LiveClusterState.Present(readOnly = false)
            case _ => (_: ClusterId) => LiveClusterState.Removed
          }
        )
        first <- op(live, logger)
        second <- op(live, logger)
        totalReads <- reads.get
      } yield (first, second, totalReads)

    for {
      readCase <- runCase((reg, _) => SubjectVersionsUseCase.make[IO](reg).versions(configured.id, subject))
      listCase <- runCase((reg, log) =>
        SubjectListUseCase.make[IO](reg, log).list(alice, configured.id, SubjectQuery.Default)
      )
      checkCase <- runCase((reg, _) =>
        CompatibilityCheckUseCase
          .make[IO](reg)
          .check(configured.id, subject, VersionSelector.Latest, proposed)
      )
      writeCase <- runCase((reg, log) =>
        SetCompatibilityUseCase
          .make[IO](reg, AuditSink.noop[IO], log)
          .setGlobal(alice, configured.id, CompatibilityLevel.Full)
      )
    } yield List(readCase, listCase, checkCase, writeCase).foreach { case (first, second, totalReads) =>
      assert(first.isRight, s"expected first atomic resolve to succeed, got $first")
      assertEquals(second.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(totalReads, 2, "each resolve must read live cluster state exactly once")
    }
  }
}
