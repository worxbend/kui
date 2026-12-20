package kui.allinone

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Comparator

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.{asStringAlways, basicRequest}
import sttp.model.Uri

import kui.config.{KuiConfig, ServerConfig, TelemetryConfig, UrlPolicy}
import kui.kernel.{Host, Port}
import kui.observability.{ContextKeys, Telemetry}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Verifies that all-in-one config loading honors `KUI_ALLOW_PRIVATE_UPSTREAMS` while preserving
  * `UrlPolicy.Strict` when unset, matching `ServiceMain.run` and `gateway.app.Main.loadConfig`.
  */
final class AllInOneConfigSuite extends KuiIOSuite {

  private def deleteRecursively(root: Path): IO[Unit] =
    IO.blocking {
      if Files.exists(root) then {
        val walk = Files.walk(root)
        try
          walk
            .sorted(Comparator.reverseOrder())
            .forEach { path =>
              val _ = Files.deleteIfExists(path)
            }
        finally walk.close()
      }
    }

  private def configFileWithSchemaRegistry(url: String): Resource[IO, String] =
    Resource
      .make(IO.blocking(Files.createTempDirectory("kui-allinone-config")))(deleteRecursively)
      .evalMap { directory =>
        IO.blocking {
          val file = directory.resolve("kui.yaml")
          val contents =
            s"""kui:
               |  clusters:
               |    - id: local
               |      name: Local
               |      bootstrapServers: "localhost:9092"
               |      schemaRegistry:
               |        url: "$url"
               |""".stripMargin
          val _ = Files.write(file, contents.getBytes(StandardCharsets.UTF_8))
          file.toString
        }
      }

  test("loopback and private upstream URLs are rejected under UrlPolicy.Strict when env var is unset") {
    val files = for {
      loopbackPath <- configFileWithSchemaRegistry("http://localhost:8081")
      privateIpPath <- configFileWithSchemaRegistry("http://10.96.4.7:8081")
    } yield (loopbackPath, privateIpPath)

    files.use { case (loopbackPath, privateIpPath) =>
      for {
        loopback <- AllInOne.loadConfig(List(s"--config=$loopbackPath"), Map.empty)
        privateIp <- AllInOne.loadConfig(List(s"--config=$privateIpPath"), Map.empty)
      } yield {
        loopback match {
          case Right(_) => fail("expected loopback URL to be rejected under UrlPolicy.Strict")
          case Left(errors) => assert(errors.keys.exists(_.contains("schemaRegistry.url")), errors.render)
        }
        privateIp match {
          case Right(_) => fail("expected private-network URL to be rejected under UrlPolicy.Strict")
          case Left(errors) => assert(errors.keys.exists(_.contains("schemaRegistry.url")), errors.render)
        }
      }
    }
  }

  test("KUI_ALLOW_PRIVATE_UPSTREAMS=true permits loopback and RFC1918/ClusterIP upstream URLs") {
    val env = Map(UrlPolicy.AllowPrivateUpstreams -> "true")
    val files = for {
      loopbackPath <- configFileWithSchemaRegistry("http://localhost:8081")
      privateIpPath <- configFileWithSchemaRegistry("http://10.96.4.7:8081")
    } yield (loopbackPath, privateIpPath)

    files.use { case (loopbackPath, privateIpPath) =>
      for {
        loopback <- AllInOne.loadConfig(List(s"--config=$loopbackPath"), env)
        privateIp <- AllInOne.loadConfig(List(s"--config=$privateIpPath"), env)
      } yield {
        val first = loopback.fold(errors => fail(errors.render), identity)
        val second = privateIp.fold(errors => fail(errors.render), identity)

        assertEquals(first.clusters.head.schemaRegistry.map(_.urls.head.value), Some("http://localhost:8081"))
        assertEquals(
          second.clusters.head.schemaRegistry.map(_.urls.head.value),
          Some("http://10.96.4.7:8081")
        )
      }
    }
  }

  test("public upstream URLs are accepted when KUI_ALLOW_PRIVATE_UPSTREAMS is unset") {
    configFileWithSchemaRegistry("https://registry.example.com").use { path =>
      AllInOne
        .loadConfig(List(s"--config=$path"), Map.empty)
        .map { loaded =>
          val config = loaded.fold(errors => fail(errors.render), identity)
          assertEquals(
            config.clusters.head.schemaRegistry.map(_.urls.head.value),
            Some("https://registry.example.com")
          )
        }
    }
  }

  test("AllInOne.serverWithTelemetry wraps logger with spanAware (trace_id/span_id) and logs drainMs") {
    val loaded = KuiConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/")
    )
    val config = AllInOneConfig.from(loaded)

    Telemetry.resource[IO](AllInOne.ServiceName, TelemetryConfig.Default).use { telemetry =>
      for {
        logger <- FakeStructuredLogger[IO]
        response <- (
          AllInOne.serverWithTelemetry(
            config = config,
            policy = UrlPolicy.Dev,
            telemetry = telemetry,
            logger = logger,
            drainTimeout = 10.millis
          ),
          HttpClientFs2Backend.resource[IO]()
        ).tupled.use { (binding, backend) =>
          basicRequest
            .get(
              Uri.unsafeParse(s"http://localhost:${binding.port}/api/v1/clusters/local/topics?pageSize=bad")
            )
            .response(asStringAlways)
            .send(backend)
        }
        entries <- logger.entries
      } yield {
        assertEquals(response.code.code, 400, response.body)

        val tracedEntry = entries
          .find(e => e.level == "warn" && e.context.contains(ContextKeys.TraceId))
          .getOrElse(fail(s"expected a warn log entry with trace_id inside active span, got: $entries"))
        val traceId = tracedEntry.context.getOrElse(ContextKeys.TraceId, "")
        val spanId = tracedEntry.context.getOrElse(ContextKeys.SpanId, "")
        assertEquals(traceId.length, 32, traceId)
        assert(traceId.exists(_ != '0'), traceId)
        assertEquals(spanId.length, 16, spanId)
        assert(spanId.exists(_ != '0'), spanId)

        val drainEntry = entries
          .find(_.message.contains(s"${AllInOne.ServiceName} stopped after draining for"))
          .getOrElse(fail(s"expected drainMs shutdown log entry, got: ${entries.map(_.message)}"))
        assert(drainEntry.context.contains("drainMs"), drainEntry.context.toString)
      }
    }
  }
}
