package kui.allinone

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Comparator

import cats.effect.{IO, Resource}

import kui.config.UrlPolicy
import kui.testkit.KuiIOSuite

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
}
