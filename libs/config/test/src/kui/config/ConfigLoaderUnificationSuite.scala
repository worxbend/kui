package kui.config

import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.DurationInt

import cats.data.Validated
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.Secret
import kui.testkit.KuiSuite

/** Verifies the unified pure decoding, cross-field checking, boolean normalization, section-owned key
  * schemas, and parameterized upstream auth decoding in `libs/config`.
  */
final class ConfigLoaderUnificationSuite extends KuiSuite {

  private def loadYaml(
      yaml: String,
      env: Map[String, String] = Map.empty,
      args: List[String] = Nil
  ): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource
      .loadFrom[IO](args, List(ConfigFixtures.yaml(yaml)), env, UrlPolicy.Dev)
      .unsafeRunSync()

  test("readPure evaluates field.read at most once on the winning layer and ignores shadowed layers") {
    val cliCalls = new AtomicInteger(0)
    val doc = Document(
      "shadowed.yaml",
      io.circe.yaml.parser.parse("kui:\n  server:\n    port: not-a-number\n").toOption.get
    )
    val layers = Layers(
      cli = Map("kui.server.port" -> "9090"),
      env = Map("KUI_SERVER_PORT" -> "also-invalid"),
      files = List(doc)
    )
    val portField = field(
      "kui.server.port",
      "a port",
      raw => {
        val _ = cliCalls.incrementAndGet()
        raw.toIntOption.toRight(s"'$raw' is not an int")
      },
      8080
    )

    assertEquals(readPure(portField, layers), 9090.validNel)
    assertEquals(cliCalls.get(), 1)

    val failingCalls = new AtomicInteger(0)
    val badLayers = Layers(
      cli = Map("kui.server.port" -> "https://user:s3cret@bad-port"),
      env = Map("KUI_SERVER_PORT" -> "8080"),
      files = List(doc)
    )
    val failingField = field(
      "kui.server.port",
      "a port",
      raw => {
        val _ = failingCalls.incrementAndGet()
        Left(s"cannot parse $raw")
      }
    )

    readPure(failingField, badLayers) match {
      case Validated.Invalid(problems) =>
        assertEquals(problems.toList.size, 1)
        assertEquals(problems.head.key, "kui.server.port")
        assertEquals(problems.head.source, ConfigSourceName.Cli)
        assert(!problems.head.problem.contains("s3cret"), problems.head.problem)
        assert(problems.head.problem.contains("://***@bad-port"), problems.head.problem)
      case Validated.Valid(other) => fail(s"expected Invalid, got $other")
    }
    assertEquals(failingCalls.get(), 1)

    val secretCalls = new AtomicInteger(0)
    val secretField = Field(
      "kui.secret",
      "a non-empty secret",
      _ => {
        val _ = secretCalls.incrementAndGet()
        Left("bad secret")
      },
      None,
      secret = true
    )
    readPure(secretField, Layers(Map("kui.secret" -> "top-secret-canary"), Map.empty, Nil)) match {
      case Validated.Invalid(problems) =>
        assert(!problems.head.problem.contains("top-secret-canary"), problems.head.problem)
        assert(problems.head.problem.contains(Secret.Redacted), problems.head.problem)
      case Validated.Valid(other) => fail(s"expected Invalid, got $other")
    }
    assertEquals(secretCalls.get(), 1)
  }

  test("check2 runs cross-field rules only when both decoded inputs are valid and accumulates errors") {
    val errA = ConfigProblem("kui.a", "bad a", ConfigSourceName.Default)
    val errB = ConfigProblem("kui.b", "bad b", ConfigSourceName.Default)
    val crossErr = ConfigProblem("kui.b", "b < a", ConfigSourceName.Default)

    val rule: (Int, Int) => Problems[Unit] = (a, b) => if b < a then crossErr.invalidNel else ().validNel

    assertEquals(check2(10.validNel, 5.validNel)(rule), crossErr.invalidNel)
    assertEquals(check2(5.validNel, 10.validNel)(rule), ().validNel)
    assertEquals(check2(errA.invalidNel[Int], 5.validNel)(rule), ().validNel)
    assertEquals(check2(10.validNel, errB.invalidNel[Int])(rule), ().validNel)
    assertEquals(check2(errA.invalidNel[Int], errB.invalidNel[Int])(rule), ().validNel)

    val yaml =
      """kui:
        |  clusters:
        |    - name: AdminCheck
        |      bootstrapServers: broker:9092
        |      admin:
        |        requestTimeout: 30s
        |        apiTimeout: 10s
        |        chunkSize: 9999
        |""".stripMargin
    loadYaml(yaml) match {
      case Left(errors) =>
        assertEquals(
          errors.problems.toList.map(_.key).sorted,
          List("kui.clusters.0.admin.apiTimeout", "kui.clusters.0.admin.chunkSize")
        )
      case Right(_) => fail("expected both chunkSize and apiTimeout problems")
    }
  }

  test("boolean parsing trims and normalizes consistently across ConfigReader, ConfigLayers, and security") {
    val _ = summon[ClusterSecurityConfig.Lookup =:= ConfigReader.Lookup]

    val previous = Locale.getDefault
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"))
      List("true", " TRUE ", "yes", " YES ", "on", " On ").foreach { raw =>
        assertEquals(ConfigReader.readBoolean(raw), Right(true), clue = raw)
        assertEquals(ConfigLayers.readBoolean(raw), Right(true), clue = raw)
      }
      List("false", " FALSE ", "no", " NO ", "off", " Off ").foreach { raw =>
        assertEquals(ConfigReader.readBoolean(raw), Right(false), clue = raw)
        assertEquals(ConfigLayers.readBoolean(raw), Right(false), clue = raw)
      }
      List("maybe", "1", "0", "   ").foreach { raw =>
        assert(ConfigReader.readBoolean(raw).isLeft, clue = raw)
        assert(ConfigLayers.readBoolean(raw).isLeft, clue = raw)
      }

      val yaml =
        """kui:
          |  server:
          |    devInsecureCookies: " YES "
          |  auth:
          |    type: form
          |    users:
          |      - name: ada
          |        passwordHash: "pbkdf2-sha256$210000$c2FsdA$aGFzaA"
          |        mustChangePassword: " ON "
          |  rbac:
          |    roles:
          |      - name: devs
          |        clusters: [local]
          |        subjects:
          |          - provider: FORM
          |            kind: group
          |            value: "devs.*"
          |            isRegex: " YES "
          |        permissions:
          |          - resource: TOPIC
          |            value: ".*"
          |            actions: [VIEW]
          |  clusters:
          |    - name: Local
          |      id: local
          |      bootstrapServers: broker:9092
          |      readOnly: " True "
          |      security:
          |        protocol: SSL
          |        ssl:
          |          verifyHostname: " OFF "
          |""".stripMargin

      val loaded = loadYaml(yaml).fold(errors => fail(errors.render), identity)
      assertEquals(loaded.gateway.devInsecureCookies, true)
      assertEquals(loaded.auth.users.head.mustChangePassword, true)
      assertEquals(loaded.rbac.roles.head.subjects.head.isRegex, true)
      assertEquals(loaded.clusters.head.readOnly, true)
      loaded.clusters.head.security match {
        case kui.kernel.cluster.ClusterSecurity.Ssl(tls) => assertEquals(tls.verifyHostname, false)
        case other => fail(s"expected SSL, got $other")
      }
    } finally Locale.setDefault(previous)
  }

  test("consolidated ConfigReader.denseIndices validates dense, non-zero-start, and gapped lists") {
    assertEquals(ConfigReader.denseIndices("kui.items", Nil), ().validNel)
    assertEquals(ConfigReader.denseIndices("kui.items", List(0, 1, 2)), ().validNel)
    assertEquals(ConfigReader.denseIndices("kui.items", "items", List(0, 1)), ().validNel)

    ConfigReader.denseIndices("kui.items", List(1, 2)) match {
      case Validated.Invalid(problems) =>
        assertEquals(problems.head.key, "kui.items.1")
        assert(problems.head.problem.contains("starts at 0"), problems.head.problem)
      case Validated.Valid(_) => fail("expected non-zero start to fail")
    }

    ConfigReader.denseIndices("kui.items", "items", List(0, 2)) match {
      case Validated.Invalid(problems) =>
        assertEquals(problems.head.key, "kui.items.2")
        assert(problems.head.problem.contains("items"), problems.head.problem)
        assert(problems.head.problem.contains("2 follows 0"), problems.head.problem)
      case Validated.Valid(_) => fail("expected gapped indices to fail")
    }
  }

  test("UnknownKeysCheck.Known is the duplicate-free union of all section-owned key lists") {
    val assembled =
      KuiConfigSource.keys ++
        StoreConfigSection.keys ++
        TopicsAndAlertsConfigSection.keys ++
        ProfileClientConfigSection.keys ++
        MetricsConfigSection.keys ++
        ClusterConfigSection.keys ++
        AuthConfigSection.keys ++
        RbacConfigSection.keys

    assertEquals(UnknownKeysCheck.Known, assembled)
    val duplicates = assembled.groupBy(identity).collect { case (path, group) if group.sizeIs > 1 => path }
    assertEquals(duplicates.toList, Nil)

    val authLeaves = UpstreamAuthConfig.keysUnder("auth").toSet
    val tlsLeaves = HttpTlsConfig.keysUnder("tls").toSet
    assert(authLeaves.subsetOf(MetricsConfigSection.MetricsSourceEnvLeafPaths))
    assert(tlsLeaves.subsetOf(MetricsConfigSection.MetricsSourceEnvLeafPaths))

    val metricsSourceKeys = MetricsConfigSection.keys.toSet
    MetricsConfigSection.MetricsSourceEnvLeafPaths.foreach { leaf =>
      val expectedPattern = List("kui", "metrics", "sources", "*") ++ leaf.split('.').toList
      assert(metricsSourceKeys.contains(expectedPattern), s"missing metrics source key $expectedPattern")
    }
  }

  test("ProfileClientConfigSection decodes independently and populates KuiConfig.clusterProfiles") {
    val absent = ProfileClientConfigSection.decode(
      Layers(
        cli = Map(
          "kui.clusterProfiles.reconnectBackoff" -> "30s",
          "kui.clusterProfiles.maxReconnectBackoff" -> "5s"
        ),
        env = Map.empty,
        files = Nil
      ),
      UrlPolicy.Dev
    )
    assertEquals(absent, None.validNel)

    val valid = ProfileClientConfigSection.decode(
      Layers(
        cli = Map(
          "kui.clusterProfiles.url" -> "http://kui-cluster:8081",
          "kui.clusterProfiles.reconnectBackoff" -> "2s",
          "kui.clusterProfiles.maxReconnectBackoff" -> "10s"
        ),
        env = Map.empty,
        files = Nil
      ),
      UrlPolicy.Dev
    )
    valid match {
      case Validated.Valid(Some(cfg)) =>
        assertEquals(cfg.url.value, "http://kui-cluster:8081")
        assertEquals(cfg.reconnectBackoff, 2.seconds)
        assertEquals(cfg.maxReconnectBackoff, 10.seconds)
      case other => fail(s"expected valid ProfileClientConfig, got $other")
    }

    val loaded = loadYaml(
      """kui:
        |  clusterProfiles:
        |    url: http://kui-cluster:8081
        |""".stripMargin
    ).fold(errors => fail(errors.render), identity)
    assertEquals(loaded.clusterProfiles, loaded.topics.clusterProfiles)
    assertEquals(loaded.clusterProfiles.map(_.url.value), Some("http://kui-cluster:8081"))
  }

  test("decodeUpstreamAuth enforces custom allowed mechanism sets without disclosing credentials") {
    val layers = Layers(
      cli = Map(
        "kui.up.auth.type" -> "oauth",
        "kui.up.auth.tokenEndpoint" -> "https://issuer.example/token",
        "kui.up.auth.clientId" -> "kui",
        "kui.up.auth.clientSecret" -> "oauth-secret-canary"
      ),
      env = Map.empty,
      files = Nil
    )
    val restricted = ConfigLayers
      .decodeUpstreamAuth[IO](
        layers,
        "kui.up.auth",
        "test upstream",
        UrlPolicy.Dev,
        allowed = Set(UpstreamAuthConfig.Mechanism.None, UpstreamAuthConfig.Mechanism.Basic)
      )
      .unsafeRunSync()

    restricted match {
      case Validated.Invalid(problems) =>
        assertEquals(problems.head.key, "kui.up.auth.type")
        assertEquals(problems.head.problem, "is 'oauth', which is not supported for this test upstream")
        assert(!problems.head.render.contains("oauth-secret-canary"), problems.head.render)
      case Validated.Valid(other) => fail(s"expected disallowed oauth to fail, got $other")
    }
  }
}
