package kui.kafka

import scala.concurrent.duration.*

import cats.effect.IO
import org.apache.kafka.clients.producer.ProducerConfig

import kui.kernel.ClusterId
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.testkit.KuiIOSuite

/** That every KUI producer carries bounded timeouts, a unique `client.id`, and the durability guards. */
final class ProducerFactorySuite extends KuiIOSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def properties(conn: ClusterConnection = connection): IO[Map[String, String]] =
    ProducerFactory.settings[IO](conn).use {
      case Left(error) => IO.raiseError(new AssertionError(s"settings failed: $error"))
      case Right(settings) => IO.pure(settings.properties)
    }

  test("durabilityGuardsAndClusterTimeoutDefaultsReachProducerSettings") {
    val tuned = connection.copy(
      admin = AdminTuning.default.copy(requestTimeout = 8.seconds, apiTimeout = 15.seconds)
    )

    properties(tuned).map { props =>
      assertEquals(props.get(ProducerConfig.ACKS_CONFIG), Some("all"))
      assertEquals(props.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG), Some("true"))
      assertEquals(props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("8000"))
      assertEquals(props.get(ProducerConfig.MAX_BLOCK_MS_CONFIG), Some("15000"))
      assertEquals(props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), Some("15000"))
    }
  }

  test("deliveryTimeoutRespectsKafkaLingerInvariantWhenRequestEqualsApiTimeout") {
    val equalTimeouts = connection.copy(
      admin = AdminTuning.default.copy(requestTimeout = 10.seconds, apiTimeout = 10.seconds)
    )

    properties(equalTimeouts).map { props =>
      val requestMs = props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG).map(_.toLong)
      val deliveryMs = props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG).map(_.toLong)

      assertEquals(requestMs, Some(10000L))
      assert(deliveryMs.exists(_ >= 10005L), s"expected delivery.timeout.ms >= 10005, got $deliveryMs")
    }
  }

  test("operatorOverridesWinOverTimeoutDefaultsWhileDurabilityGuardsHold") {
    val overridden = connection.copy(
      overrides = ClientProperties.fromRaw(
        Map(
          ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> "4321",
          ProducerConfig.MAX_BLOCK_MS_CONFIG -> "9876",
          ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG -> "12345",
          ProducerConfig.ACKS_CONFIG -> "0",
          ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG -> "false"
        )
      )
    )

    properties(overridden).map { props =>
      assertEquals(props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("4321"))
      assertEquals(props.get(ProducerConfig.MAX_BLOCK_MS_CONFIG), Some("9876"))
      assertEquals(props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), Some("12345"))
      assertEquals(props.get(ProducerConfig.ACKS_CONFIG), Some("all"))
      assertEquals(props.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG), Some("true"))
    }
  }

  test("eachProducerSettingsGetsAUniqueClientId") {
    for {
      first <- properties()
      second <- properties()
    } yield {
      val firstId = first.getOrElse(ProducerConfig.CLIENT_ID_CONFIG, fail("missing client.id"))
      val secondId = second.getOrElse(ProducerConfig.CLIENT_ID_CONFIG, fail("missing client.id"))

      assert(firstId.startsWith("kui-producer-prod-"), firstId)
      assert(secondId.startsWith("kui-producer-prod-"), secondId)
      assertNotEquals(firstId, secondId)
    }
  }

  test("overridingRequestTimeoutAlonePreservesKafkaDeliveryTimeoutInvariant") {
    val overridden = connection.copy(
      overrides = ClientProperties.fromRaw(
        Map(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> "90000")
      )
    )

    properties(overridden).map { props =>
      assertEquals(props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("90000"))
      assertEquals(props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), Some("90005"))
    }
  }

  test("overridingLingerMsAlonePreservesKafkaDeliveryTimeoutInvariant") {
    val overridden = connection.copy(
      overrides = ClientProperties.fromRaw(
        Map(ProducerConfig.LINGER_MS_CONFIG -> "40000")
      )
    )

    properties(overridden).map { props =>
      assertEquals(props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("30000"))
      assertEquals(props.get(ProducerConfig.LINGER_MS_CONFIG), Some("40000"))
      assertEquals(props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), Some("70000"))
    }
  }

  test("overridingBothRequestTimeoutAndLingerMsPreservesDeliveryTimeoutInvariant") {
    val overridden = connection.copy(
      overrides = ClientProperties.fromRaw(
        Map(
          ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> "45000",
          ProducerConfig.LINGER_MS_CONFIG -> "25000"
        )
      )
    )

    properties(overridden).map { props =>
      assertEquals(props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("45000"))
      assertEquals(props.get(ProducerConfig.LINGER_MS_CONFIG), Some("25000"))
      assertEquals(props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), Some("70000"))
    }
  }

  test("nonNumericOrNegativeTimeoutOverridesFallBackWithoutThrowing") {
    val overridden = connection.copy(
      overrides = ClientProperties.fromRaw(
        Map(
          ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG -> "not-a-number",
          ProducerConfig.LINGER_MS_CONFIG -> "-10"
        )
      )
    )

    properties(overridden).map { props =>
      assertEquals(props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG), Some("60000"))
    }
  }
}
