package kui.ksql.app

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.IO
import io.circe.Printer
import io.circe.parser.parse
import io.circe.syntax.*
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.config.{ClusterConfig, KsqlSettings, SafeUrl, UpstreamAuthConfig, UrlPolicy}
import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.{ClusterId, RoleName, Secret, UserName}
import kui.ksql.api.KsqlApi
import kui.ksql.contract.dto.StatementRequestDto
import kui.ksql.contract.dto.StatementRequestDto.given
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

  test("a configured cursor key is used, and the line says so") {
    FakeStructuredLogger[IO].flatMap { logger =>
      KsqlWiring.signingKey[IO](Some(Secret("a-configured-secret")), logger).flatMap { key =>
        logger.entries.map { entries =>
          assertEquals(new String(key.value, "UTF-8"), "a-configured-secret")
          assert(clue(entries.map(_.message)).exists(_.contains("configured kui.streaming.cursorKey")))
        }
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
          cursorKey = Some(Secret("test-cursor-key")),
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
}
