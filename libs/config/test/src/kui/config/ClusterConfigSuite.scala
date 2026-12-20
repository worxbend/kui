package kui.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import kui.kernel.cluster.PropertyValue
import kui.testkit.KuiSuite

/** That `kui.clusters[]` is read the way the operator documentation says it is, and that a file with several
  * mistakes in it produces several messages rather than one per restart.
  *
  * This is the cluster half of M1's "configuration fails at startup with all errors accumulated in one
  * message" exit criterion. The other half — an unknown key and an invalid URL — is `ValidationSuite`'s, and
  * `accumulatesEveryClusterProblem` asserts the two halves add up rather than shadowing each other.
  */
final class ClusterConfigSuite extends KuiSuite {

  private def load(
      files: List[Path],
      env: Map[String, String] = Map.empty
  ): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource.loadFrom[IO](Nil, files, env, UrlPolicy.Dev).unsafeRunSync()

  private def problems(result: Either[ConfigErrors, KuiConfig]): List[ConfigProblem] =
    result match {
      case Left(errors) => errors.problems.toList.sortBy(_.key)
      case Right(_) => fail("expected the load to fail, but it succeeded")
    }

  private def loaded(result: Either[ConfigErrors, KuiConfig]): KuiConfig =
    result.fold(errors => fail(errors.render), identity)

  test("accumulatesEveryClusterProblem") {
    val found = problems(load(List(ConfigFixtures.fixture("clusters-multiple-errors.yaml"))))

    assertEquals(
      found.map(_.key),
      List(
        "kui.clusters.0.bootstrapServers",
        "kui.clusters.0.security.mechanism",
        "kui.clusters.1.security.password"
      )
    )
    assert(found.head.problem.contains("host:port"), found.head.problem)
    assert(found(1).problem.contains("SCRAM-SHA-512"), found(1).problem)
    assert(found(2).problem.contains("KUI_PROD_PASSWORD"), found(2).problem)
  }

  test("noProblemEchoesASecret") {
    val found = problems(
      load(
        List(ConfigFixtures.fixture("clusters-multiple-errors.yaml")),
        env = Map("KUI_CLUSTERS_1_SECURITY_PASSWORD" -> "hunter2")
      )
    )

    assert(found.forall(problem => !problem.render.contains("hunter2")), found.map(_.render).mkString("\n"))
  }

  test("unknownKeyUnderAClusterIsRejected") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: One
        |      bootstrapServer: broker:9092
        |""".stripMargin
    )

    val found = problems(load(List(file)))

    assert(
      found.exists(problem => problem.key == "kui.clusters.0.bootstrapServer"),
      found.map(_.key).mkString(", ")
    )
  }

  test("propertiesAreNotSubjectToUnknownKeyChecking") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: One
        |      bootstrapServers: broker:9092
        |      properties:
        |        a.property.kui.has.never.heard.of: 7
        |""".stripMargin
    )

    val config = loaded(load(List(file)))

    assertEquals(
      config.clusters.head.properties.get("a.property.kui.has.never.heard.of"),
      Some(PropertyValue.Plain("7"))
    )
  }

  test("propertiesFromTheEnvironmentAreRejectedWithTheReason") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: One
        |      bootstrapServers: broker:9092
        |""".stripMargin
    )

    val found = problems(
      load(List(file), env = Map("KUI_CLUSTERS_0_PROPERTIES_SSL_CIPHER_SUITES" -> "TLS_AES_256_GCM_SHA384"))
    )

    assertEquals(found.map(_.key), List("kui.clusters.<n>.properties"))
    assert(found.head.problem.contains("KUI_CLUSTERS_0_PROPERTIES_SSL_CIPHER_SUITES"), found.head.problem)
    assert(found.head.problem.contains("env:NAME"), found.head.problem)
  }

  test("emptyClusterListLoads") {
    val file = ConfigFixtures.yaml("kui:\n  clusters: []\n")

    assertEquals(loaded(load(List(file))).clusters, Nil)
  }

  test("noClustersAtAllLoads") {
    assertEquals(loaded(load(Nil)).clusters, Nil)
  }

  test("sparseIndexIsRejected") {
    val found = problems(
      load(
        Nil,
        env = Map(
          "KUI_CLUSTERS_0_NAME" -> "Zero",
          "KUI_CLUSTERS_0_BOOTSTRAPSERVERS" -> "a:9092",
          "KUI_CLUSTERS_2_NAME" -> "Two",
          "KUI_CLUSTERS_2_BOOTSTRAPSERVERS" -> "b:9092"
        )
      )
    )

    assertEquals(found.map(_.key), List("kui.clusters.2"))
    assert(found.head.problem.contains("2 follows 0"), found.head.problem)
  }

  test("duplicateSlugIsRejectedNamingBothClusters") {
    val found = problems(load(List(ConfigFixtures.fixture("clusters-duplicate-slug.yaml"))))

    assertEquals(found.map(_.key), List("kui.clusters.0.id"))
    assert(found.head.problem.contains("'Production EU'"), found.head.problem)
    assert(found.head.problem.contains("'production-eu'"), found.head.problem)
  }

  test("anExplicitIdSurvivesARename") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: Production EU (renamed)
        |      id: prod-eu
        |      bootstrapServers: broker:9092
        |""".stripMargin
    )

    assertEquals(loaded(load(List(file))).clusters.map(_.id.value), List("prod-eu"))
  }

  test("theWholeMechanismTableLoadsFromOneFile") {
    val config = loaded(
      load(
        List(ConfigFixtures.fixture("clusters-all-mechanisms.yaml")),
        env = Map("KUI_PROD_PASSWORD" -> "s3cret", "KUI_OAUTH_SECRET" -> "oauth-s3cret")
      )
    )

    assertEquals(config.clusters.size, 10)
    assertEquals(
      config.clusters.map(_.id.value).take(3),
      List("local-development", "production-eu", "staging-plain")
    )
    assertEquals(config.clusters(1).readOnly, true)
    assertEquals(config.clusters.head.readOnly, false)
  }

  test("propertiesSurviveVerbatimAndAreRedactedByKeyPattern") {
    val config = loaded(
      load(
        List(ConfigFixtures.fixture("clusters-all-mechanisms.yaml")),
        env = Map("KUI_PROD_PASSWORD" -> "s3cret", "KUI_OAUTH_SECRET" -> "oauth-s3cret")
      )
    )

    val mtls = config.clusters.find(_.name == "Mutual TLS").getOrElse(fail("the mTLS cluster is missing"))

    assertEquals(
      mtls.properties.get("ssl.cipher.suites"),
      Some(PropertyValue.Plain("TLS_AES_256_GCM_SHA384"))
    )
    assertEquals(
      mtls.properties.get("ssl.truststore.password").map(_.unsafeValue),
      Some("overridden-secret")
    )
    assertEquals(mtls.properties.redactedValues("ssl.truststore.password"), "***")
    assert(!mtls.toString.contains("overridden-secret"), mtls.toString)
  }

  test("aClusterNameLongerThanTheLimitIsRejected") {
    val file = ConfigFixtures.yaml(
      s"""kui:
         |  clusters:
         |    - name: ${"n" * (ClusterConfig.MaxNameLength + 1)}
         |      bootstrapServers: broker:9092
         |""".stripMargin
    )

    assertEquals(problems(load(List(file))).map(_.key), List("kui.clusters.0.name"))
  }

  test("clusterPropertiesRedactPassphrasePasswdAndProxyAuthConsistentlyWithIsSecretProperty") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: Redaction Check
        |      bootstrapServers: broker:9092
        |      properties:
        |        tls.passphrase: passphrase-canary
        |        my.passwd: passwd-canary
        |        proxy.auth: auth-canary
        |        client.id: kui-cluster
        |""".stripMargin
    )

    val cluster = loaded(load(List(file))).clusters.head

    List("tls.passphrase", "my.passwd", "proxy.auth").foreach { key =>
      assertEquals(ClusterConfig.isSecretProperty(key), true, clue = key)
      assert(
        cluster.properties.get(key).exists {
          case PropertyValue.Sensitive(_) => true
          case PropertyValue.Plain(_) => false
        },
        s"expected $key to be classified as Sensitive"
      )
      assertEquals(cluster.properties.redactedValues(key), "***", clue = key)
    }

    assertEquals(cluster.properties.get("client.id"), Some(PropertyValue.Plain("kui-cluster")))
    assertEquals(cluster.properties.unsafeValues("tls.passphrase"), "passphrase-canary")
    assertEquals(cluster.properties.unsafeValues("my.passwd"), "passwd-canary")
    assertEquals(cluster.properties.unsafeValues("proxy.auth"), "auth-canary")
    assert(!cluster.toString.contains("passphrase-canary"), cluster.toString)
    assert(!cluster.toString.contains("passwd-canary"), cluster.toString)
    assert(!cluster.toString.contains("auth-canary"), cluster.toString)
  }

  test("clusterRawPropertiesResolveEnvAndFileSecretRefsAndReportMissingRefs") {
    val secretFile = Files.createTempFile("kui-cluster-prop-secret", ".txt")
    secretFile.toFile.deleteOnExit()
    val _ = Files.writeString(secretFile, "file-jaas-secret-canary\n", StandardCharsets.UTF_8)

    val validFile = ConfigFixtures.yaml(
      s"""kui:
         |  clusters:
         |    - name: Secret Props
         |      bootstrapServers: broker:9092
         |      properties:
         |        ssl.truststore.password: "env:KUI_PROP_TRUSTSTORE_PW"
         |        sasl.jaas.config: "file:${secretFile.toString}"
         |        ssl.cipher.suites: "TLS_AES_256_GCM_SHA384"
         |""".stripMargin
    )

    val cluster = loaded(
      load(List(validFile), env = Map("KUI_PROP_TRUSTSTORE_PW" -> "env-truststore-canary"))
    ).clusters.head

    assertEquals(cluster.properties.unsafeValues("ssl.truststore.password"), "env-truststore-canary")
    assertEquals(cluster.properties.unsafeValues("sasl.jaas.config"), "file-jaas-secret-canary")
    assertEquals(cluster.properties.unsafeValues("ssl.cipher.suites"), "TLS_AES_256_GCM_SHA384")
    assertEquals(cluster.properties.redactedValues("ssl.truststore.password"), "***")
    assertEquals(cluster.properties.redactedValues("sasl.jaas.config"), "***")
    assert(!cluster.toString.contains("env-truststore-canary"), cluster.toString)
    assert(!cluster.toString.contains("file-jaas-secret-canary"), cluster.toString)

    val missingFile = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: Missing Secret Prop
        |      bootstrapServers: broker:9092
        |      properties:
        |        ssl.truststore.password: "env:MISSING_CLUSTER_PROP_PW"
        |        proxy.auth: "env:KUI_PROP_PRESENT_AUTH"
        |""".stripMargin
    )

    val found = problems(
      load(List(missingFile), env = Map("KUI_PROP_PRESENT_AUTH" -> "present-auth-canary"))
    )
    assertEquals(found.map(_.key), List("kui.clusters.0.properties.ssl.truststore.password"))
    assertEquals(found.head.source, ConfigSourceName.File(missingFile.toString))
    assert(found.head.problem.contains("MISSING_CLUSTER_PROP_PW"), found.head.problem)
    assert(!found.head.render.contains("present-auth-canary"), found.head.render)
  }

  test("partial schemaRegistry and ksql blocks without url are rejected instead of ignored") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: Partial Ecosystem
        |      bootstrapServers: broker:9092
        |      schemaRegistry:
        |        callTimeout: 10s
        |        auth:
        |          type: basic
        |          username: kui
        |          password: sr-partial-secret-canary
        |      ksql:
        |        callTimeout: 30s
        |        streamTimeout: 10s
        |        auth:
        |          type: basic
        |          username: kui
        |          password: ksql-partial-secret-canary
        |""".stripMargin
    )

    val found = problems(load(List(file)))
    assertEquals(
      found.map(_.key),
      List(
        "kui.clusters.0.ksql.streamTimeout",
        "kui.clusters.0.ksql.url",
        "kui.clusters.0.schemaRegistry.url"
      )
    )
    val rendered = found.map(_.render).mkString("\n")
    assert(!rendered.contains("sr-partial-secret-canary"), rendered)
    assert(!rendered.contains("ksql-partial-secret-canary"), rendered)
  }

  test("cluster id validation accumulates alongside other cluster errors without duplicating name errors") {
    val badExplicitId = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: Good Name
        |      id: "Not A Valid Id"
        |      bootstrapServers: ""
        |""".stripMargin
    )
    assertEquals(
      problems(load(List(badExplicitId))).map(_.key),
      List("kui.clusters.0.bootstrapServers", "kui.clusters.0.id")
    )

    val unslugifiableName = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: "!!!"
        |      bootstrapServers: ""
        |""".stripMargin
    )
    assertEquals(
      problems(load(List(unslugifiableName))).map(_.key),
      List("kui.clusters.0.bootstrapServers", "kui.clusters.0.id")
    )

    val missingNameNoExplicitId = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: ""
        |      bootstrapServers: ""
        |""".stripMargin
    )
    assertEquals(
      problems(load(List(missingNameNoExplicitId))).map(_.key),
      List("kui.clusters.0.bootstrapServers", "kui.clusters.0.name")
    )
  }
}
