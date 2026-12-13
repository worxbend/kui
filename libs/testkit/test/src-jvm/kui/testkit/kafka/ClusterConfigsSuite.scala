package kui.testkit.kafka

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import cats.effect.{IO, Resource}
import munit.CatsEffectSuite

import kui.config.{ClusterConfig, KuiConfigSource, UrlPolicy}
import kui.kernel.ClusterId
import kui.kernel.cluster.*

/** Pure unit coverage of [[ClusterConfigs]] across all three [[KafkaTopology]] modes without requiring
  * Docker.
  */
final class ClusterConfigsSuite extends CatsEffectSuite {

  private val id: ClusterId = ClusterId.unsafe("fixture-cluster")

  private def broker(
      topology: KafkaTopology,
      bootstrap: String = "localhost:19092",
      materials: Option[TlsMaterials] = None,
      credentials: Option[ScramCredentials] = None
  ): RunningBroker =
    RunningBroker(
      topology = topology,
      bootstrapServers = bootstrap,
      clientProperties = Map("bootstrap.servers" -> bootstrap),
      materials = materials,
      credentials = credentials,
      logs = () => ""
    )

  private def loadYaml(yaml: String): IO[ClusterConfig] =
    Resource
      .make(IO.blocking {
        val file = Files.createTempFile("kui-cluster-configs-", ".yaml")
        val _ = Files.write(file, yaml.getBytes(StandardCharsets.UTF_8))
        file
      })(file => IO.blocking(Files.deleteIfExists(file)).void)
      .use { file =>
        KuiConfigSource.loadFrom[IO](Nil, List(file), Map.empty, UrlPolicy.Dev).map {
          case Right(config) =>
            assertEquals(config.clusters.size, 1)
            config.clusters.head
          case Left(errors) =>
            fail(s"generated YAML failed to load: ${errors.render}")
        }
      }

  test("Plaintext topology produces Plaintext ClusterConfig and round-trips through YAML") {
    val running = broker(KafkaTopology.Plaintext, bootstrap = "localhost:19092")
    val configured = ClusterConfigs.forBroker(running, id)
    val yaml = ClusterConfigs.yamlFor(running, id)

    assertEquals(configured.id, id)
    assertEquals(configured.name, id.value)
    assertEquals(configured.bootstrapServers.value, "localhost:19092")
    assertEquals(configured.security, ClusterSecurity.Plaintext)
    assertEquals(configured.readOnly, false)
    assert(!yaml.contains("security:"), yaml)

    loadYaml(yaml).map { loaded =>
      assertEquals(loaded.id, configured.id)
      assertEquals(loaded.bootstrapServers, configured.bootstrapServers)
      assertEquals(loaded.security, ClusterSecurity.Plaintext)
    }
  }

  test(
    "SaslScram topology uses broker credentials or defaults to KafkaFixture.scramUser and round-trips YAML"
  ) {
    val customCreds = ScramCredentials("custom-user", "custom-pass")
    val customBroker =
      broker(KafkaTopology.SaslScram, bootstrap = "localhost:19093", credentials = Some(customCreds))
    val defaultBroker = broker(KafkaTopology.SaslScram, bootstrap = "localhost:19094", credentials = None)

    val customConfig = ClusterConfigs.forBroker(customBroker, id)
    val defaultConfig = ClusterConfigs.forBroker(defaultBroker, id)

    customConfig.security match {
      case ClusterSecurity.Sasl(SaslProtocol.SaslPlaintext, SaslMechanism.ScramSha512(user, pass), None) =>
        assertEquals(user, "custom-user")
        assertEquals(pass.value, "custom-pass")
      case other => fail(s"unexpected security: $other")
    }

    defaultConfig.security match {
      case ClusterSecurity.Sasl(SaslProtocol.SaslPlaintext, SaslMechanism.ScramSha512(user, pass), None) =>
        assertEquals(user, KafkaFixture.scramUser.username)
        assertEquals(pass.value, KafkaFixture.scramUser.password)
      case other => fail(s"unexpected security: $other")
    }

    for {
      loadedCustom <- loadYaml(ClusterConfigs.yamlFor(customBroker, id))
      loadedDefault <- loadYaml(ClusterConfigs.yamlFor(defaultBroker, id))
    } yield {
      assertEquals(loadedCustom.bootstrapServers, customConfig.bootstrapServers)
      assertEquals(loadedCustom.security.securityProtocol, "SASL_PLAINTEXT")
      assertEquals(loadedCustom.security.saslMechanism.map(_.wireName), Some("SCRAM-SHA-512"))
      assertEquals(loadedDefault.bootstrapServers, defaultConfig.bootstrapServers)
      assertEquals(loadedDefault.security.saslMechanism.map(_.wireName), Some("SCRAM-SHA-512"))
    }
  }

  test(
    "MutualTls topology configures PKCS12 truststore/keystore with hostname verification and round-trips YAML"
  ) {
    val tls = TlsMaterials(
      truststore = Path.of("/tmp/kui-test-truststore.p12"),
      truststorePassword = "trust-password",
      keystore = Path.of("/tmp/kui-test-keystore.p12"),
      keystorePassword = "key-store-password",
      keyPassword = "private-key-password"
    )
    val running = broker(KafkaTopology.MutualTls, bootstrap = "localhost:19095", materials = Some(tls))
    val configured = ClusterConfigs.forBroker(running, id)
    val yaml = ClusterConfigs.yamlFor(running, id)

    configured.security match {
      case ClusterSecurity.Ssl(ssl) =>
        assertEquals(ssl.verifyHostname, true)
        assertEquals(
          ssl.truststore.map(t => (t.source, t.password.map(_.value), t.storeType)),
          Some(
            (
              StoreSource.FromPath(tls.truststore.toAbsolutePath.toString),
              Some("trust-password"),
              StoreType.Pkcs12
            )
          )
        )
        assertEquals(
          ssl.keystore.map(k => (k.source, k.password.map(_.value), k.keyPassword.map(_.value), k.storeType)),
          Some(
            (
              StoreSource.FromPath(tls.keystore.toAbsolutePath.toString),
              Some("key-store-password"),
              Some("private-key-password"),
              StoreType.Pkcs12
            )
          )
        )
      case other => fail(s"expected ClusterSecurity.Ssl, got $other")
    }

    val withoutMaterials = broker(KafkaTopology.MutualTls, materials = None)
    assertEquals(
      ClusterConfigs.forBroker(withoutMaterials, id).security,
      ClusterSecurity.Ssl(TlsConfig(None, None, verifyHostname = true, None, None))
    )
    assert(!ClusterConfigs.yamlFor(withoutMaterials, id).contains("security:"))

    loadYaml(yaml).map { loaded =>
      assertEquals(loaded.bootstrapServers, configured.bootstrapServers)
      loaded.security match {
        case ClusterSecurity.Ssl(ssl) =>
          assertEquals(ssl.verifyHostname, true)
          assertEquals(
            ssl.truststore.map(_.source),
            Some(StoreSource.FromPath(tls.truststore.toAbsolutePath.toString))
          )
          assertEquals(ssl.truststore.flatMap(_.password).map(_.value), Some("trust-password"))
          assertEquals(
            ssl.keystore.map(_.source),
            Some(StoreSource.FromPath(tls.keystore.toAbsolutePath.toString))
          )
          assertEquals(ssl.keystore.flatMap(_.password).map(_.value), Some("key-store-password"))
          assertEquals(ssl.keystore.flatMap(_.keyPassword).map(_.value), Some("private-key-password"))
        case other => fail(s"expected loaded ClusterSecurity.Ssl, got $other")
      }
    }
  }
}
