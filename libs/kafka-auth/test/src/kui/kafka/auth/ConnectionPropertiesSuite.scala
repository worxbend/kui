package kui.kafka.auth

import java.io.ByteArrayOutputStream
import java.nio.file.{Files as JFiles, Path as JPath}
import java.security.KeyStore
import java.util.Base64

import scala.util.Using

import cats.effect.{IO, Ref}

import kui.kernel.cluster.*
import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, Secret}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The seam between the three pieces of this module: the classpath check, the materializer and the renderer.
  *
  * Each is tested on its own elsewhere. What is only testable here is the order they run in and the lifetime
  * they share — that a misconfigured deployment fails before writing a private key, and that the path in the
  * returned properties is gone when the properties are.
  */
final class ConnectionPropertiesSuite extends KuiIOSuite {

  private val storePassword = "changeit".toCharArray

  private def storeBase64: String = {
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, storePassword)

    val bytes = new ByteArrayOutputStream()
    store.store(bytes, storePassword)

    Base64.getEncoder.encodeToString(bytes.toByteArray)
  }

  private def connection(
      security: ClusterSecurity,
      id: ClusterId = ClusterId.unsafe("prod")
  ): ClusterConnection = ClusterConnection(
    id = id,
    bootstrapServers = BootstrapServers.unsafe("broker:9093"),
    security = security,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val inlineTls: ClusterSecurity = ClusterSecurity.Ssl(
    TlsConfig.default.copy(
      truststore = Some(
        TrustStoreRef(
          StoreSource.Inline(Secret(storeBase64)),
          Some(Secret("changeit")),
          StoreType.Pkcs12
        )
      )
    )
  )

  test("materializedPathsReachTheRenderedProperties") {
    ConnectionProperties
      .resource[IO](connection(inlineTls), ClientPurpose.Admin, "kui-admin-prod-1")
      .use {
        case Left(error) => IO(fail(error.message))
        case Right(properties) =>
          IO {
            val location = properties
              .get("ssl.truststore.location")
              .map(_.unsafeValue)
              .getOrElse(fail("no truststore location was rendered"))

            assert(JFiles.exists(JPath.of(location)), s"$location was named but not written")
            assertEquals(properties.get("ssl.truststore.type").map(_.unsafeValue), Some("PKCS12"))
            assertEquals(properties.get("client.id").map(_.unsafeValue), Some("kui-admin-prod-1"))
          }
      }
  }

  test("propertiesAreInvalidatedWithTheResource") {
    val located = Ref.unsafe[IO, Option[String]](None)

    for {
      _ <- ConnectionProperties
        .resource[IO](connection(inlineTls), ClientPurpose.Admin, "kui-admin-prod-1")
        .use {
          case Left(error) => IO(fail(error.message))
          case Right(properties) =>
            located.set(properties.get("ssl.truststore.location").map(_.unsafeValue))
        }
      location <- located.get
    } yield assert(
      location.exists(path => !JFiles.exists(JPath.of(path))),
      "the truststore outlived the properties that named it"
    )
  }

  test("turningHostnameVerificationOffIsWarnedAboutInTheLogOfTheProcessThatDidIt") {
    // `report`'s own reason: "turning certificate hostname checking off is a decision that should
    // appear in the log of every process that made it, not only in the configuration file of the
    // person who made it". Deleting the warning left all 279 cases in this module and its two
    // neighbours green — the one class of TLS downgrade KUI accepts became silent.
    val insecure = ClusterSecurity.Ssl(TlsConfig.default.copy(verifyHostname = false))

    FakeStructuredLogger[IO].flatMap { fake =>
      ConnectionProperties
        .resource[IO](connection(insecure), ClientPurpose.Admin, "kui-admin-prod-1", Some(fake))
        .use(_ => fake.entries)
        .map { entries =>
          val warnings = entries.filter(_.level == "warn")
          assertEquals(warnings.size, 1, clue = entries.toString)
          assert(
            warnings.head.message.contains("prod"),
            clue = s"the warning does not say which cluster: ${warnings.head.message}"
          )
          assert(
            warnings.head.message.contains("hostname verification"),
            clue = warnings.head.message
          )
        }
    }
  }

  test("a cluster that verifies hostnames is not warned about") {
    // The other half, so the case above cannot be satisfied by warning on every TLS connection.
    FakeStructuredLogger[IO].flatMap { fake =>
      ConnectionProperties
        .resource[IO](connection(inlineTls), ClientPurpose.Admin, "kui-admin-prod-1", Some(fake))
        .use(_ => fake.entries)
        .map(entries => assertEquals(entries.count(_.level == "warn"), 0, clue = entries.toString))
    }
  }

  test("clearingHostnameVerificationViaOverridesEmitsTheHostnameVerificationWarning") {
    val blankAlgorithms = List("", "   ", "\t")

    blankAlgorithms.foldLeft(IO.unit) { (acc, rawAlgorithm) =>
      acc >> {
        val overridden = connection(inlineTls).copy(
          overrides = ClientProperties.fromRaw(
            Map("ssl.endpoint.identification.algorithm" -> rawAlgorithm)
          )
        )

        FakeStructuredLogger[IO].flatMap { fake =>
          ConnectionProperties
            .resource[IO](overridden, ClientPurpose.Admin, "kui-admin-prod-1", Some(fake))
            .use(_ => fake.entries)
            .map { entries =>
              val warnings = entries.filter(_.level == "warn")
              assertEquals(warnings.size, 1, clue = s"algorithm='$rawAlgorithm', entries=$entries")
              assert(
                warnings.head.message.contains("prod") &&
                  warnings.head.message.contains("hostname verification"),
                clue = warnings.head.message
              )
            }
        }
      }
    }
  }

  test("overrideKeepingHttpsHostnameVerificationDoesNotWarn") {
    val overridden = connection(inlineTls).copy(
      overrides = ClientProperties.fromRaw(Map("ssl.endpoint.identification.algorithm" -> "https"))
    )

    FakeStructuredLogger[IO].flatMap { fake =>
      ConnectionProperties
        .resource[IO](overridden, ClientPurpose.Admin, "kui-admin-prod-1", Some(fake))
        .use(_ => fake.entries)
        .map(entries => assertEquals(entries.count(_.level == "warn"), 0, clue = entries.toString))
    }
  }

  test("aMissingCloudHandlerFailsBeforeAnyFileIsWritten") {
    // AWS MSK IAM's login module is not on this module's classpath and never will be — the
    // coordinate is deliberately optional. The check has to run before materialization, so a
    // deployment that got its configuration wrong does not leave a keystore behind.
    val security = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.AwsMskIam(None, None, None),
      Some(
        TlsConfig.default.copy(
          truststore = Some(
            TrustStoreRef(
              StoreSource.Inline(Secret(storeBase64)),
              Some(Secret("changeit")),
              StoreType.Pkcs12
            )
          )
        )
      )
    )

    // Counted by the materializer's directory prefix for a cluster id no other test uses. Counting
    // every entry in the temporary directory, or using a shared cluster id, would make this test
    // fail for another suite's reasons: suites run in parallel forks and all of them write there.
    val misconfigured = ClusterId.unsafe("misconfigured")
    val temporaryDirectory = JPath.of(System.getProperty("java.io.tmpdir", "/tmp"))
    val ours = KeyStoreMaterializer.directoryName(misconfigured, "")

    def materializedDirectories: IO[Long] =
      IO(
        Using.resource(JFiles.list(temporaryDirectory))(
          _.filter(_.getFileName.toString.startsWith(ours)).count()
        )
      )

    for {
      before <- materializedDirectories
      result <- ConnectionProperties
        .resource[IO](connection(security, misconfigured), ClientPurpose.Admin, "kui-admin-1")
        .use(IO.pure)
      after <- materializedDirectories
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.Unsupported))
      assert(result.left.exists(_.message.contains("aws-msk-iam-auth")), "no coordinate named")
      assertEquals(after, before, "a keystore directory was created despite the classpath check failing")
    }
  }

  test("aPlaintextConnectionNeedsNoFilesystemAtAll") {
    ConnectionProperties
      .resource[IO](connection(ClusterSecurity.Plaintext), ClientPurpose.Consumer, "  ")
      .use {
        case Left(error) => IO(fail(error.message))
        case Right(properties) =>
          IO {
            assertEquals(properties.get("security.protocol").map(_.unsafeValue), Some("PLAINTEXT"))
            assertEquals(properties.get("client.id").map(_.unsafeValue), Some("kui-consumer-prod"))
            assertEquals(properties.keys.count(_.startsWith("ssl.")), 0)
          }
      }
  }

  test("aRenderFailureIsReportedAsAValueAndNamesEveryBadField") {
    // A PEM keystore with no private key: the render fails, and the failure has to arrive as a
    // `KuiError` rather than as a thrown exception, because CFGOP-001 accumulates it with every
    // other configuration problem into one startup message.
    val certificateOnly = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"

    val security = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        keystore = Some(
          KeyStoreRef(
            StoreSource.Inline(Secret(Base64.getEncoder.encodeToString(certificateOnly.getBytes))),
            None,
            None,
            StoreType.Pem
          )
        )
      )
    )

    ConnectionProperties
      .resource[IO](connection(security), ClientPurpose.Admin, "kui-admin-prod-1")
      .use(result =>
        IO {
          assert(result.isLeft, "a PEM keystore with no private key was accepted")
          assert(
            result.left.exists(_.details.exists(_.field.contains("ssl.keystore.key"))),
            result.left.map(_.message).toString
          )
        }
      )
  }

  test("aRenderFailureImmediatelyReleasesMaterializedKeystoresAndSkipsReporting") {
    val certificateOnly = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    val renderFailedId = ClusterId.unsafe("render-failed-cleanup")
    val temporaryDirectory = JPath.of(System.getProperty("java.io.tmpdir", "/tmp"))
    val prefix = KeyStoreMaterializer.directoryName(renderFailedId, "")

    def materializedDirectories: IO[Long] =
      IO(
        Using.resource(JFiles.list(temporaryDirectory))(
          _.filter(_.getFileName.toString.startsWith(prefix)).count()
        )
      )

    val security = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        verifyHostname = false,
        truststore = Some(
          TrustStoreRef(
            StoreSource.Inline(Secret(storeBase64)),
            Some(Secret("changeit")),
            StoreType.Pkcs12
          )
        ),
        keystore = Some(
          KeyStoreRef(
            StoreSource.Inline(Secret(Base64.getEncoder.encodeToString(certificateOnly.getBytes))),
            None,
            None,
            StoreType.Pem
          )
        )
      )
    )

    for {
      before <- materializedDirectories
      fake <- FakeStructuredLogger[IO]
      observed <- ConnectionProperties
        .resource[IO](connection(security, renderFailedId), ClientPurpose.Admin, "kui-admin-1", Some(fake))
        .use { result =>
          for {
            during <- materializedDirectories
            entries <- fake.entries
          } yield (result, during, entries)
        }
      after <- materializedDirectories
    } yield {
      val result = observed._1
      val during = observed._2
      val entries = observed._3
      assert(result.isLeft, s"expected render failure, got $result")
      assert(
        result.left.exists(_.details.exists(_.field.contains("ssl.keystore.key"))),
        result.left.map(_.message).toString
      )
      assertEquals(
        during,
        before,
        "materialized truststore directory remained on disk while outer Resource was still open"
      )
      assertEquals(after, before)
      assertEquals(
        entries,
        Nil,
        s"report must not emit materialization or hostname logs when rendering fails: $entries"
      )
    }
  }

  test("aFailingLoggerDuringReportReleasesMaterializedKeystoresImmediately") {
    val failingLogId = ClusterId.unsafe("report-failed-cleanup")
    val temporaryDirectory = JPath.of(System.getProperty("java.io.tmpdir", "/tmp"))
    val prefix = KeyStoreMaterializer.directoryName(failingLogId, "")

    def materializedDirectories: IO[Long] =
      IO(
        Using.resource(JFiles.list(temporaryDirectory))(
          _.filter(_.getFileName.toString.startsWith(prefix)).count()
        )
      )

    val failingLogger: org.typelevel.log4cats.Logger[IO] = new org.typelevel.log4cats.Logger[IO] {
      private val boom = IO.raiseError[Unit](new IllegalStateException("log appender full"))
      def error(message: => String): IO[Unit] = IO.unit
      def warn(message: => String): IO[Unit] = IO.unit
      def info(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = IO.unit
      def trace(message: => String): IO[Unit] = IO.unit
      def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
    }

    for {
      before <- materializedDirectories
      outcome <- ConnectionProperties
        .resource[IO](
          connection(inlineTls, failingLogId),
          ClientPurpose.Admin,
          "kui-admin-1",
          Some(failingLogger)
        )
        .use(IO.pure)
        .attempt
      after <- materializedDirectories
    } yield {
      assert(outcome.isLeft, s"expected logger failure to propagate, got $outcome")
      assertEquals(after, before, "materialized truststore leaked when report failed")
    }
  }
}
