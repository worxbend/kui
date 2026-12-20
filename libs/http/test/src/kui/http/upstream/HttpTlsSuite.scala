package kui.http.upstream

import java.net.InetAddress
import java.security.KeyStore
import java.util.Base64
import javax.net.ssl.{
  SSLException,
  SSLHandshakeException,
  TrustManagerFactory,
  X509KeyManager,
  X509TrustManager
}

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import munit.Assertions
import sttp.client4.{asStringAlways, basicRequest}
import sttp.model.Uri

import kui.config.{HttpKeyStore, HttpStoreFormat, HttpStoreMaterial, HttpTlsConfig, HttpTrustStore, UrlPolicy}
import kui.kernel.Secret
import kui.testkit.KuiIOSuite

final class HttpTlsSuite extends KuiIOSuite {
  private given Assertions = this

  test("default TLS delegates trust and client identity to JVM defaults") {
    HttpTls.prepared[IO](HttpTlsConfig.Default).map { prepared =>
      assert(prepared.usesSystemTrust)
      assertEquals(prepared.trustManagers, Nil)
      assertEquals(prepared.keyManagers, Nil)
      assertEquals(prepared.context, javax.net.ssl.SSLContext.getDefault)
    }
  }

  test("PKCS12 path stores build a custom-trust mTLS context") {
    HttpsUpstreamFixture.resource.use { materials =>
      val config = HttpTlsConfig(
        Some(materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        Some(materials.keystore(HttpStoreFormat.Pkcs12, inline = false))
      )

      HttpTls.prepared[IO](config).map(assertCustomMtls) *>
        HttpTls.resource[IO](config).use(backend => IO(assert(backend != null)))
    }
  }

  test("inline JKS stores build a custom-trust mTLS context") {
    HttpsUpstreamFixture.resource.use { materials =>
      val config = HttpTlsConfig(
        Some(materials.truststore(HttpStoreFormat.Jks, inline = true)),
        Some(materials.keystore(HttpStoreFormat.Jks, inline = true))
      )

      HttpTls.prepared[IO](config).map(assertCustomMtls) *>
        HttpTls.resource[IO](config).use(backend => IO(assert(backend != null)))
    }
  }

  test("a custom truststore replaces rather than augments JVM trust") {
    HttpsUpstreamFixture.resource.use { materials =>
      val config = HttpTlsConfig(
        Some(materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        None
      )

      HttpTls.prepared[IO](config).map { prepared =>
        val custom = prepared.trustManagers
          .collectFirst { case manager: X509TrustManager => manager }
          .getOrElse(fail("the custom context has no X509 trust manager"))
        val system = systemTrustManager
        val customSubjects = custom.getAcceptedIssuers.map(_.getSubjectX500Principal).toSet
        val systemSubjects = system.getAcceptedIssuers.map(_.getSubjectX500Principal).toSet

        assert(!prepared.usesSystemTrust)
        assertEquals(customSubjects.size, 1)
        assert(customSubjects.forall(_.getName.contains("CN=kui-testkit-ca")), customSubjects.toString)
        assert(systemSubjects.nonEmpty, "the JVM fixture has no system trust anchors")
        assertEquals(customSubjects.intersect(systemSubjects), Set.empty)
      }
    }
  }

  test("the sttp transport owns and deterministically closes its connection pool") {
    HttpsUpstreamFixture.server(requireClientCertificate = false).use { running =>
      val config =
        HttpTlsConfig(Some(running.materials.truststore(HttpStoreFormat.Pkcs12, inline = false)), None)
      val request = basicRequest.get(Uri.unsafeParse(running.url))
      for {
        backend <- HttpTls.resource[IO](config, UrlPolicy.Dev).use { backend =>
          request.send(backend).map { response =>
            assertEquals(response.code.code, 200)
            backend
          }
        }
        afterClose <- request.send(backend).attempt
      } yield TransportAssertions.assertLeftCause[HttpTls.TransportClosed](
        afterClose,
        "the connection pool survived its Resource"
      )
    }
  }

  test("invalid base64, files, passwords, stores and keys fail with sanitized errors") {
    HttpsUpstreamFixture.resource.use { materials =>
      val missingPath = "/missing/path-canary/private-store.p12"
      val badPassword = "password-canary"
      val badBase64 = "base64-canary!!!!"
      val badStore =
        Base64.getEncoder.encodeToString("store-canary".getBytes(java.nio.charset.StandardCharsets.UTF_8))
      val emptyStore = HttpsUpstreamFixture.emptyStoreBase64(HttpStoreFormat.Pkcs12, materials.password)

      val invalid = List(
        HttpTlsConfig(
          Some(
            HttpTrustStore(
              HttpStoreMaterial.Inline(Secret(badBase64)),
              Secret(materials.password),
              HttpStoreFormat.Pkcs12
            )
          ),
          None
        ) -> List(badBase64),
        HttpTlsConfig(
          Some(
            HttpTrustStore(
              HttpStoreMaterial.Location(missingPath),
              Secret(materials.password),
              HttpStoreFormat.Pkcs12
            )
          ),
          None
        ) -> List(missingPath),
        HttpTlsConfig(
          Some(
            HttpTrustStore(
              HttpStoreMaterial.Location(materials.pkcs12Truststore.toString),
              Secret(badPassword),
              HttpStoreFormat.Pkcs12
            )
          ),
          None
        ) -> List(materials.pkcs12Truststore.toString, badPassword),
        HttpTlsConfig(
          Some(
            HttpTrustStore(
              HttpStoreMaterial.Inline(Secret(badStore)),
              Secret(materials.password),
              HttpStoreFormat.Jks
            )
          ),
          None
        ) -> List(badStore, "store-canary"),
        HttpTlsConfig(
          Some(materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
          Some(
            materials
              .keystore(HttpStoreFormat.Pkcs12, inline = false)
              .copy(keyPassword = Secret(badPassword))
          )
        ) -> List(materials.pkcs12Keystore.toString, badPassword),
        HttpTlsConfig(
          Some(materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
          Some(
            HttpKeyStore(
              HttpStoreMaterial.Inline(Secret(emptyStore)),
              Secret(materials.password),
              Secret(materials.password),
              HttpStoreFormat.Pkcs12
            )
          )
        ) -> List(emptyStore, materials.password)
      )

      invalid.traverse_ { case (config, canaries) =>
        HttpTls.prepared[IO](config).attempt.map {
          case Right(_) => fail("invalid TLS material was accepted")
          case Left(error) =>
            val rendered = render(error)
            assert(error.isInstanceOf[HttpTls.InitializationFailure], rendered)
            canaries.foreach(canary => assert(!rendered.contains(canary), rendered))
        }
      }
    }
  }

  test("configured JKS and PKCS12 path trust succeeds while JVM default trust fails") {
    HttpsUpstreamFixture.server(requireClientCertificate = false).use { running =>
      for {
        defaultResult <- get(running.url, HttpTlsConfig.Default)
        configured <- HttpStoreFormat.All.traverse { format =>
          get(
            running.url,
            HttpTlsConfig(Some(running.materials.truststore(format, inline = false)), None)
          ).map(format -> _)
        }
      } yield {
        assertHandshakeFailure(defaultResult, "the generated CA unexpectedly exists in JVM trust")
        configured.foreach { case (format, result) =>
          assertEquals(result, Right("200:ok"), clue = format.wireName)
        }
      }
    }
  }

  test("hostname verification rejects a trusted certificate for the wrong loopback address") {
    HttpsUpstreamFixture.server(requireClientCertificate = false).use { running =>
      val config = HttpTlsConfig(
        Some(running.materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        None
      )

      for {
        correct <- get(running.url, config)
        wrong <- get(running.wrongHostnameUrl, config)
      } yield {
        assertEquals(correct, Right("200:ok"))
        assertHandshakeFailure(wrong, "the transport accepted a certificate that does not name 127.0.0.2")
      }
    }
  }

  test("a server requiring client authentication refuses trust-only clients") {
    HttpsUpstreamFixture.server(requireClientCertificate = true).use { running =>
      val trustOnly = HttpTlsConfig(
        Some(running.materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        None
      )

      get(running.url, trustOnly).map {
        case Right(response) => fail(s"mTLS accepted no client key: $response")
        case Left(error) =>
          // TLS 1.2 fails during the handshake with an SSLException; TLS 1.3 can fail post-handshake
          // when the server sends a certificate_required alert and closes the socket.
          val isTlsOrPeerClose = Failover.hasCause(error) {
            case _: SSLException | _: java.net.SocketException => true
            case _ => false
          }
          assert(
            isTlsOrPeerClose,
            "expected TLS alert or peer socket close for missing client certificate, got:\n" +
              TransportAssertions.renderCauseChain(error)
          )
      }
    }
  }

  test("pinned sockets preserve the authority for TLS identity, SNI and mutual authentication") {
    HttpsUpstreamFixture.server(requireClientCertificate = true).use { running =>
      val config = HttpTlsConfig(
        Some(running.materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        Some(running.materials.keystore(HttpStoreFormat.Pkcs12, inline = false))
      )
      // The certificate names localhost but not the pinned socket address 127.0.0.2.
      val correct = Uri.unsafeParse(running.wrongHostnameUrl.replace("127.0.0.2", "localhost"))
      val wrong = Uri.unsafeParse(running.url.replace("127.0.0.1", "wrong.example.test"))
      HttpTls
        .resourceWithResolver[IO](
          config,
          UrlPolicy.Dev,
          name =>
            Array(java.net.InetAddress.getByName(if name == "localhost" then "127.0.0.2" else "127.0.0.1"))
        )
        .use { backend =>
          for {
            response <- basicRequest.get(correct).send(backend)
            _ <- IO(assertEquals(response.code.code, 200))
            mismatch <- basicRequest.get(wrong).send(backend).attempt
          } yield {
            assertHandshakeFailure(
              mismatch.map(_.body.toString),
              "TLS checked the socket IP instead of the URL hostname"
            )
            assertEquals(running.serverName.get(), "wrong.example.test")
          }
        }
    }
  }

  test("JKS and PKCS12 path client stores complete mutual TLS") {
    HttpsUpstreamFixture.server(requireClientCertificate = true).use { running =>
      HttpStoreFormat.All.traverse_ { format =>
        val config = HttpTlsConfig(
          Some(running.materials.truststore(format, inline = false)),
          Some(running.materials.keystore(format, inline = false))
        )

        get(running.url, config).map(result => assertEquals(result, Right("200:ok"), clue = format.wireName))
      }
    }
  }

  test("HttpTls.resource prepares SSLContext once rather than once per pool") {
    HttpsUpstreamFixture.resource.use { materials =>
      val config = HttpTlsConfig(
        Some(materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        Some(materials.keystore(HttpStoreFormat.Pkcs12, inline = false))
      )
      for {
        calls <- Ref.of[IO, Int](0)
        _ <- HttpTls
          .resourceWithPrepared[IO](
            config,
            UrlPolicy.Dev,
            InetAddress.getAllByName,
            HttpTls.Capacity(finite = 2, streaming = 1, queuedPerPool = 2),
            cfg => calls.update(_ + 1) *> HttpTls.prepared[IO](cfg)
          )
          .use(_ => IO.unit)
        count <- calls.get
      } yield assertEquals(count, 1)
    }
  }

  test(
    "HttpTls.finiteResource prepares TLS once, serves finite HTTPS requests under cap, and closes cleanly"
  ) {
    HttpsUpstreamFixture.server(requireClientCertificate = true).use { running =>
      val config = HttpTlsConfig(
        Some(running.materials.truststore(HttpStoreFormat.Pkcs12, inline = false)),
        Some(running.materials.keystore(HttpStoreFormat.Pkcs12, inline = false))
      )
      val target = Uri.unsafeParse(running.url)
      for {
        calls <- Ref.of[IO, Int](0)
        releasedBackend <- HttpTls
          .finiteResourceWithPrepared[IO](
            config,
            UrlPolicy.Dev,
            InetAddress.getAllByName,
            maxConcurrent = 2,
            maxQueued = 1,
            cfg => calls.update(_ + 1) *> HttpTls.prepared[IO](cfg)
          )
          .use { case (backend, slots, owners) =>
            for {
              before <- slots
              responses <- List
                .fill(3)(basicRequest.get(target).response(asStringAlways).send(backend))
                .parSequence
              after <- slots
              remainingOwners <- owners
            } yield {
              assertEquals(before, 2L)
              assertEquals(responses.map(_.code.code), List(200, 200, 200))
              assertEquals(responses.map(_.body), List("ok", "ok", "ok"))
              assertEquals(after, 2L)
              assertEquals(remainingOwners, 0)
              backend
            }
          }
        count <- calls.get
        afterClose <- basicRequest.get(target).send(releasedBackend).attempt
      } yield {
        assertEquals(count, 1)
        TransportAssertions.assertLeftCause[HttpTls.TransportClosed](
          afterClose,
          "finiteResource connection pool survived its Resource"
        )
      }
    }
  }

  test("HttpTls.finiteResource rejects invalid capacities and disallowed URLs") {
    val _ = intercept[IllegalArgumentException](
      HttpTls.finiteResource[IO](HttpTlsConfig.Default, UrlPolicy.Dev, maxConcurrent = 0)
    )
    val _ = intercept[IllegalArgumentException](
      HttpTls.finiteResource[IO](HttpTlsConfig.Default, UrlPolicy.Dev, maxQueued = -1)
    )

    HttpTls.finiteResource[IO](HttpTlsConfig.Default, UrlPolicy.Strict, maxConcurrent = 1, maxQueued = 0).use {
      backend =>
        basicRequest
          .get(Uri.unsafeParse("http://127.0.0.1:8080/health"))
          .send(backend)
          .attempt
          .map(result => assertEquals(result.left.toOption, Some(HttpTls.AddressRejected())))
    }
  }

  private def assertCustomMtls(prepared: HttpTls.Prepared): Unit = {
    assert(!prepared.usesSystemTrust)
    val trust = prepared.trustManagers.collectFirst { case manager: X509TrustManager => manager }
    val keys = prepared.keyManagers.collectFirst { case manager: X509KeyManager => manager }
    assert(trust.exists(_.getAcceptedIssuers.nonEmpty), "the context has no custom trust anchor")
    assert(
      keys.exists(manager => Option(manager.getClientAliases("RSA", null)).exists(_.nonEmpty)),
      "the context has no usable client key"
    )
  }

  private def systemTrustManager: X509TrustManager = {
    val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    factory.init(Option.empty[KeyStore].orNull)
    factory.getTrustManagers
      .collectFirst { case manager: X509TrustManager => manager }
      .getOrElse(fail("the JVM has no default X509 trust manager"))
  }

  private def render(error: Throwable): String = {
    val causes =
      Iterator.iterate(Option(error))(_.flatMap(value => Option(value.getCause))).takeWhile(_.nonEmpty)
    causes.flatten.map(value => s"${value.getClass.getName}: ${value.getMessage}").mkString("\n")
  }

  private def assertHandshakeFailure(result: Either[Throwable, String], accepted: String): Unit =
    result match {
      case Right(_) => fail(accepted)
      case Left(error) =>
        val causes = Iterator.iterate(Option(error))(_.flatMap(value => Option(value.getCause)))
        assert(
          causes.takeWhile(_.nonEmpty).flatten.exists(_.isInstanceOf[SSLHandshakeException]),
          render(error)
        )
    }

  private def get(url: String, config: HttpTlsConfig): IO[Either[Throwable, String]] = {
    val target = Uri.parse(url).fold(error => fail(error), identity)
    HttpTls
      .resource[IO](config, UrlPolicy.Dev)
      .use(
        basicRequest
          .get(target)
          .readTimeout(5.seconds)
          .response(asStringAlways)
          .send(_)
          .map(response => s"${response.code.code}:${response.body}")
      )
      .attempt
  }
}
