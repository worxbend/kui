package kui.config.store

import java.nio.charset.StandardCharsets
import java.util.Base64

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.noop.NoOpFactory

import kui.config.{StoreConfig, StoreEncryptionConfig, StoreKafkaConfig}
import kui.kernel.Secret
import kui.kernel.cluster.{BootstrapServers, ClusterSecurity}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Verifies `ConfigStoreResource`'s lifecycle, all four configuration branches, fail-fast keyring validation,
  * and `StoreError.toKuiError` mappings.
  */
final class ConfigStoreResourceSuite extends KuiIOSuite {

  private given LoggerFactory[IO] = NoOpFactory[IO]

  private val kafkaStub: StoreKafkaConfig = StoreKafkaConfig(
    bootstrapServers = BootstrapServers.unsafe("127.0.0.1:1"),
    security = ClusterSecurity.Plaintext,
    properties = Map.empty
  )

  test("bootstrapAdminResourceIsReleasedBeforeSubsequentStepsRun") {
    for {
      released <- Ref.of[IO, Boolean](false)
      adminResource = Resource.make(IO.unit)(_ => released.set(true))
      releasedDuringUse <- ConfigStoreResource
        .runBootstrap(adminResource)(_ => IO.pure(Right(())))
        .use(_ => released.get)
    } yield assert(
      releasedDuringUse,
      "the bootstrap admin resource must be released immediately after ensureTopics, not held for the store lifetime"
    )
  }

  test("bootstrapAdminResourceIsReleasedWhenEnsureTopicsFails") {
    for {
      released <- Ref.of[IO, Boolean](false)
      adminResource = Resource.make(IO.unit)(_ => released.set(true))
      outcome <- ConfigStoreResource
        .runBootstrap(adminResource)(_ =>
          IO.pure(Left(StoreError.TopicIncompatible("__kui_config", "cleanup.policy", "compact", "delete")))
        )
        .use(_ => IO.unit)
        .attempt
      wasReleased <- released.get
    } yield {
      outcome match {
        case Left(err: IllegalStateException) =>
          val msg = Option(err.getMessage).getOrElse("")
          assert(msg.contains("KUI-STORE-TOPIC-INCOMPATIBLE"), s"missing error code in: $msg")
          assert(msg.contains("__kui_config"), s"missing topic name in: $msg")
          assert(msg.contains("compact"), s"missing expected policy in: $msg")
          assert(msg.contains("delete"), s"missing found policy in: $msg")
        case other =>
          fail(s"expected IllegalStateException for incompatible topic, got $other")
      }
      assert(wasReleased, "the bootstrap admin resource must be released on failure")
    }
  }

  test("resourceReturnsEmptyStoreAndLogsInfoWhenNeitherKafkaNorDirIsConfigured") {
    for {
      logger <- FakeStructuredLogger[IO]
      result <- ConfigStoreResource
        .resource[IO](StoreConfig.Default, "test-empty", logger)
        .use { store =>
          for {
            clusters <- store.list(StoreSection.Cluster)
            health <- store.health
            write <- store.put(StoreKey(StoreSection.Cluster, "c1"), io.circe.Json.obj(), None, "tester")
          } yield (clusters, health, write)
        }
      entries <- logger.entries
    } yield {
      val clusters = result._1
      val health = result._2
      val write = result._3
      assertEquals(clusters, Nil)
      assert(!health.writable)
      assertEquals(write.left.map(_.code.wire), Left("KUI-STORE-NOT-CONFIGURED"))
      assert(
        entries.exists(e => e.level == "info" && e.message.contains("read-only empty metadata")),
        s"expected info log for empty metadata store, got $entries"
      )
    }
  }

  test("resourceReturnsFileStoreEnforcingConfiguredMaxFileBytes") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    val padding = "x" * 512
    StoreFixtures.writeInto(
      root,
      "cluster/oversized.json",
      s"""{"envelopeVersion":1,"key":"cluster/oversized","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{"pad":"$padding"}}"""
    )
    val config = StoreConfig.Default.copy(dir = Some(root), maxFileBytes = 256L)

    for {
      logger <- FakeStructuredLogger[IO]
      result <- ConfigStoreResource
        .resource[IO](config, "test-file", logger)
        .use { store =>
          for {
            settings <- store.get(StoreKey.SettingsGlobal)
            oversized <- store.get(StoreKey(StoreSection.Cluster, "oversized"))
            health <- store.health
          } yield (settings, oversized, health)
        }
    } yield {
      val settings = result._1
      val oversized = result._2
      val health = result._3
      assert(settings.isDefined, "normal record within maxFileBytes must load")
      assertEquals(oversized, None)
      assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Cluster, "oversized")))
      assert(!health.writable)
    }
  }

  test("resourceFailsFastWhenKafkaIsConfiguredWithoutEncryption") {
    val config = StoreConfig.Default.copy(kafka = Some(kafkaStub), encryption = None)

    for {
      logger <- FakeStructuredLogger[IO]
      outcome <- ConfigStoreResource.resource[IO](config, "test-no-enc", logger).use(_ => IO.unit).attempt
    } yield outcome match {
      case Left(err: IllegalStateException) =>
        val msg = Option(err.getMessage).getOrElse("")
        assert(msg.contains("kui.store.kafka.*"), s"missing kafka config reference in: $msg")
        assert(msg.contains("kui.store.encryption"), s"missing encryption config reference in: $msg")
      case other =>
        fail(s"expected IllegalStateException when encryption is missing, got $other")
    }
  }

  test("resourceFailsFastOnInvalidBase64AndWrongLengthEncryptionKeyWithoutEchoingMaterial") {
    val badBase64Material = "!!!not-valid-base64-secret-material!!!"
    val shortKeyMaterial =
      Base64.getEncoder.encodeToString("16-byte-key-only".getBytes(StandardCharsets.UTF_8))

    val invalidBase64Config = StoreConfig.Default.copy(
      kafka = Some(kafkaStub),
      encryption = Some(StoreEncryptionConfig(Map("k1" -> Secret(badBase64Material)), "k1"))
    )
    val shortKeyConfig = StoreConfig.Default.copy(
      kafka = Some(kafkaStub),
      encryption = Some(StoreEncryptionConfig(Map("k1" -> Secret(shortKeyMaterial)), "k1"))
    )

    for {
      logger <- FakeStructuredLogger[IO]
      badBase64Outcome <- ConfigStoreResource
        .resource[IO](invalidBase64Config, "test-bad-b64", logger)
        .use(_ => IO.unit)
        .attempt
      shortKeyOutcome <- ConfigStoreResource
        .resource[IO](shortKeyConfig, "test-short-key", logger)
        .use(_ => IO.unit)
        .attempt
    } yield {
      badBase64Outcome match {
        case Left(err: IllegalStateException) =>
          val msg = Option(err.getMessage).getOrElse("")
          assert(msg.contains(ErrorCode.StoreCrypto.wire), s"missing KUI-STORE-CRYPTO in: $msg")
          assert(!msg.contains(badBase64Material), s"error message must never echo key material: $msg")
        case other =>
          fail(s"expected IllegalStateException for invalid base64 key, got $other")
      }

      shortKeyOutcome match {
        case Left(err: IllegalStateException) =>
          val msg = Option(err.getMessage).getOrElse("")
          assert(msg.contains(ErrorCode.StoreCrypto.wire), s"missing KUI-STORE-CRYPTO in: $msg")
          assert(!msg.contains(shortKeyMaterial), s"error message must never echo key material: $msg")
        case other =>
          fail(s"expected IllegalStateException for wrong-length key, got $other")
      }
    }
  }

  test("storeErrorToKuiErrorCoversAllTenVariantsWithExactCodeAndMessage") {
    val cases: List[(StoreError, ErrorCode)] = List(
      StoreError.InvalidKey("bad", "missing slash") -> ErrorCode.StoreEnvelope,
      StoreError.UnsupportedEnvelope(99, Set(1, 2)) -> ErrorCode.StoreEnvelope,
      StoreError.MalformedRecord("cluster/a", "missing version") -> ErrorCode.StoreEnvelope,
      StoreError.UnknownKeyId("k9", Set("k1", "k2")) -> ErrorCode.StoreCrypto,
      StoreError.DecryptionFailed("k1", "security.password") -> ErrorCode.StoreCrypto,
      StoreError.InvalidKeyMaterial("k1", "expected 32 bytes") -> ErrorCode.StoreCrypto,
      StoreError.TopicIncompatible("__kui_config", "cleanup.policy", "compact", "delete") ->
        ErrorCode.StoreTopicIncompatible,
      StoreError.ReplayTimeout("__kui_config", 100L, 500L, 30000L) -> ErrorCode.StoreReplayTimeout,
      StoreError.WriteTimeout(42L, 10000L) -> ErrorCode.Timeout,
      StoreError.Unreachable("broker:9092", "no broker answered") -> ErrorCode.StoreUnavailable
    )

    // Exhaustive match ensures compiler enforcement if a new StoreError variant is added.
    val observedTags: Set[String] = cases.map { (error, expectedCode) =>
      val tag = error match {
        case _: StoreError.InvalidKey => "InvalidKey"
        case _: StoreError.UnsupportedEnvelope => "UnsupportedEnvelope"
        case _: StoreError.MalformedRecord => "MalformedRecord"
        case _: StoreError.UnknownKeyId => "UnknownKeyId"
        case _: StoreError.DecryptionFailed => "DecryptionFailed"
        case _: StoreError.InvalidKeyMaterial => "InvalidKeyMaterial"
        case _: StoreError.TopicIncompatible => "TopicIncompatible"
        case _: StoreError.ReplayTimeout => "ReplayTimeout"
        case _: StoreError.WriteTimeout => "WriteTimeout"
        case _: StoreError.Unreachable => "Unreachable"
      }
      assertEquals(error.code, expectedCode, clue = tag)
      assertEquals(
        StoreError.toKuiError(error),
        InfrastructureError.Remote(expectedCode, error.message, Nil),
        clue = tag
      )
      tag
    }.toSet

    assertEquals(observedTags.size, 10)
  }

  test("failingOrThrowingLoggerNeverAbortsEmptyStoreOrTearsDownAcquiredKafkaStore") {
    val loggers = List(
      "raised" -> StoreFixtures.failingLogger(IO.raiseError(new RuntimeException("logger raised"))),
      "sync-throw" -> StoreFixtures.failingLogger(throw new IllegalStateException("logger sync throw"))
    )

    loggers.traverse_ { case (label, badLogger) =>
      for {
        // 1. Empty store branch survives failing/throwing logger.
        emptyClusters <- ConfigStoreResource
          .resource[IO](StoreConfig.Default, "test-empty-bad-log", badLogger)
          .use(_.list(StoreSection.Cluster))
        // 2. Kafka acquisition branch keeps live store open and does not prematurely release it when
        // the post-replay info log fails or throws.
        released <- Ref.of[IO, Boolean](false)
        openStore = (_: Unit) => Resource.make(IO.pure(ConfigStore.empty[IO]))(_ => released.set(true))
        releasedDuringUse <- ConfigStoreResource
          .acquireKafka[IO, Unit](
            keyring = IO.unit,
            bootstrap = Resource.unit[IO],
            openStore = openStore,
            clientId = "test-kafka-bad-log",
            logger = badLogger
          )
          .use(_ => released.get)
        releasedAfterUse <- released.get
      } yield {
        assertEquals(emptyClusters, Nil, clue = label)
        assertEquals(
          releasedDuringUse,
          false,
          s"[$label] live store must not be torn down when post-replay logging fails"
        )
        assertEquals(releasedAfterUse, true, clue = label)
      }
    }
  }
}
