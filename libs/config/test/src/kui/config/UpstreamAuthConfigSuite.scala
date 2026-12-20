package kui.config

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import kui.kernel.Secret
import kui.testkit.KuiSuite

final class UpstreamAuthConfigSuite extends KuiSuite {

  private def load(yaml: String): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource
      .loadFrom[IO](Nil, List(ConfigFixtures.yaml(yaml)), Map.empty, UrlPolicy.Dev)
      .unsafeRunSync()

  private def legacyCluster(section: String): String =
    s"""kui:
       |  clusters:
       |    - name: local
       |      bootstrapServers: kafka:9092
       |$section""".stripMargin

  test("bearer material stays redacted in the shared authentication value") {
    val auth = UpstreamAuthConfig.Bearer(Secret("bearer-canary"))

    assertEquals(auth.describe, "bearer token")
    assert(!auth.toString.contains("bearer-canary"), auth.toString)
    assert(!auth.describe.contains("bearer-canary"), auth.describe)
  }

  test("Schema Registry, Connect, and ksqlDB reject bearer without disclosing the token") {
    val documents = List(
      legacyCluster("""      schemaRegistry:
                      |        url: http://schema-registry:8081
                      |        auth:
                      |          type: bearer
                      |          token: sr-token-canary
                      |""".stripMargin),
      legacyCluster("""      connect:
                      |        - url: http://connect:8083
                      |          auth:
                      |            type: bearer
                      |            token: connect-token-canary
                      |""".stripMargin),
      legacyCluster("""      ksql:
                      |        url: http://ksql:8088
                      |        auth:
                      |          type: bearer
                      |          token: ksql-token-canary
                      |""".stripMargin)
    )

    documents.foreach { yaml =>
      val rendered = load(yaml) match {
        case Left(errors) => errors.render
        case Right(_) => fail("a legacy upstream accepted bearer authentication")
      }
      assert(rendered.contains("bearer"), rendered)
      assert(rendered.contains("not supported"), rendered)
      assert(!rendered.contains("token-canary"), rendered)
    }
  }

  test("OAuth tokenEndpoint enforces HTTPS under Strict and rejects fragments under all policies") {
    def loadWithPolicy(yaml: String, policy: UrlPolicy): Either[ConfigErrors, KuiConfig] =
      KuiConfigSource
        .loadFrom[IO](Nil, List(ConfigFixtures.yaml(yaml)), Map.empty, policy)
        .unsafeRunSync()

    def oauthDocs(endpoint: String): List[(String, String)] = List(
      "kui.clusters.0.schemaRegistry.auth.tokenEndpoint" -> legacyCluster(
        s"""      schemaRegistry:
           |        url: https://schema-registry.example.com:8081
           |        auth:
           |          type: oauth
           |          tokenEndpoint: $endpoint
           |          clientId: kui
           |          clientSecret: sr-oauth-secret-canary
           |""".stripMargin
      ),
      "kui.clusters.0.connect.0.auth.tokenEndpoint" -> legacyCluster(
        s"""      connect:
           |        - url: https://connect.example.com:8083
           |          auth:
           |            type: oauth
           |            tokenEndpoint: $endpoint
           |            clientId: kui
           |            clientSecret: connect-oauth-secret-canary
           |""".stripMargin
      ),
      "kui.clusters.0.ksql.auth.tokenEndpoint" -> legacyCluster(
        s"""      ksql:
           |        url: https://ksql.example.com:8088
           |        auth:
           |          type: oauth
           |          tokenEndpoint: $endpoint
           |          clientId: kui
           |          clientSecret: ksql-oauth-secret-canary
           |""".stripMargin
      )
    )

    // Plaintext public HTTP is refused under Strict and permitted under Dev.
    oauthDocs("http://login.example.com/oauth2/token").foreach { case (expectedKey, yaml) =>
      loadWithPolicy(yaml, UrlPolicy.Strict) match {
        case Left(errors) =>
          assertEquals(errors.problems.toList.map(_.key), List(expectedKey))
          assert(!errors.render.contains("oauth-secret-canary"), errors.render)
        case Right(_) => fail(s"Strict accepted plaintext HTTP tokenEndpoint for $expectedKey")
      }
      assert(
        loadWithPolicy(yaml, UrlPolicy.Dev).isRight,
        s"Dev should accept HTTP tokenEndpoint for $expectedKey"
      )
    }

    // Fragment components are refused under both Strict and Dev (RFC 6749 §3.2).
    List(
      "https://login.example.com/oauth2/token#frag",
      "https://login.example.com/oauth2/token#"
    ).foreach { endpoint =>
      oauthDocs(endpoint).foreach { case (expectedKey, yaml) =>
        List(UrlPolicy.Strict, UrlPolicy.Dev).foreach { policy =>
          loadWithPolicy(yaml, policy) match {
            case Left(errors) =>
              assertEquals(errors.problems.toList.map(_.key), List(expectedKey), clue = s"$policy $endpoint")
              assert(!errors.render.contains("oauth-secret-canary"), errors.render)
            case Right(_) => fail(s"$policy accepted fragment tokenEndpoint $endpoint for $expectedKey")
          }
        }
      }
    }

    // Query parameters on HTTPS token endpoints remain valid under both policies (RFC 6749 §3.2).
    oauthDocs("https://login.example.com/oauth2/token?api-version=2024").foreach { case (expectedKey, yaml) =>
      assert(
        loadWithPolicy(yaml, UrlPolicy.Strict).isRight,
        s"Strict should accept HTTPS tokenEndpoint with query for $expectedKey"
      )
      assert(
        loadWithPolicy(yaml, UrlPolicy.Dev).isRight,
        s"Dev should accept HTTPS tokenEndpoint with query for $expectedKey"
      )
    }
  }
}
