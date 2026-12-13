package kui.allinone

import java.nio.charset.StandardCharsets
import java.nio.file.Files

import kui.config.UrlPolicy
import kui.testkit.KuiIOSuite

/** Verifies that all-in-one config loading honors `KUI_ALLOW_PRIVATE_UPSTREAMS` while preserving
  * `UrlPolicy.Strict` when unset, matching `ServiceMain.run` and `gateway.app.Main.loadConfig`.
  */
final class AllInOneConfigSuite extends KuiIOSuite {

  private def configFileWithSchemaRegistry(url: String): String = {
    val directory = Files.createTempDirectory("kui-allinone-config")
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
    directory.toFile.deleteOnExit()
    file.toFile.deleteOnExit()
    file.toString
  }

  test("loopback and private upstream URLs are rejected under UrlPolicy.Strict when env var is unset") {
    for {
      loopback <- AllInOne.loadConfig(
        List(s"--config=${configFileWithSchemaRegistry("http://localhost:8081")}"),
        Map.empty
      )
      privateIp <- AllInOne.loadConfig(
        List(s"--config=${configFileWithSchemaRegistry("http://10.96.4.7:8081")}"),
        Map.empty
      )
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

  test("KUI_ALLOW_PRIVATE_UPSTREAMS=true permits loopback and RFC1918/ClusterIP upstream URLs") {
    val env = Map(UrlPolicy.AllowPrivateUpstreams -> "true")

    for {
      loopback <- AllInOne.loadConfig(
        List(s"--config=${configFileWithSchemaRegistry("http://localhost:8081")}"),
        env
      )
      privateIp <- AllInOne.loadConfig(
        List(s"--config=${configFileWithSchemaRegistry("http://10.96.4.7:8081")}"),
        env
      )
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

  test("public upstream URLs are accepted when KUI_ALLOW_PRIVATE_UPSTREAMS is unset") {
    AllInOne
      .loadConfig(
        List(s"--config=${configFileWithSchemaRegistry("https://registry.example.com")}"),
        Map.empty
      )
      .map { loaded =>
        val config = loaded.fold(errors => fail(errors.render), identity)
        assertEquals(
          config.clusters.head.schemaRegistry.map(_.urls.head.value),
          Some("https://registry.example.com")
        )
      }
  }
}
