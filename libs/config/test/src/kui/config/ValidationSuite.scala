package kui.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import kui.testkit.KuiSuite

/** That a bad configuration fails at startup, says everything that is wrong, and never prints a secret while
  * doing it.
  *
  * The alternative — the one every operator has lived through — is a process that starts, ignores the key
  * that was mistyped, and reveals the problem at three in the morning as a null pointer.
  */
final class ValidationSuite extends KuiSuite {

  private def load(
      files: List[Path],
      env: Map[String, String] = Map.empty,
      policy: UrlPolicy = UrlPolicy.Dev
  ): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource.loadFrom[IO](Nil, files, env, policy).unsafeRunSync()

  private def problems(result: Either[ConfigErrors, KuiConfig]): List[ConfigProblem] =
    result match {
      case Left(errors) => errors.problems.toList
      case Right(_) => fail("expected the load to fail, but it succeeded")
    }

  test("the complete valid fixture loads, and every key in it reaches the model") {
    val loaded =
      load(List(ConfigFixtures.fixture("valid.yaml"))).fold(errors => fail(errors.render), identity)

    assertEquals(loaded.server.port.value, 9090)
    assertEquals(loaded.server.basePath, "/kui")
    assertEquals(loaded.gateway.readinessInterval.toMillis, 5000L)
    assertEquals(loaded.gateway.services.keySet.map(_.value), Set("cluster", "topic"))
    assertEquals(loaded.gateway.services.head._2.maxConcurrent.value, 8)
    assertEquals(loaded.gateway.cors, CorsConfig(enabled = true, List("https://console.example.com")))
    assertEquals(loaded.gateway.principalKeys.map(_.kid), List("k1"))
    assertEquals(loaded.telemetry.logFormat, LogFormat.Text)
    assertEquals(loaded.telemetry.prometheusPort.map(_.value), Some(9464))
    assertEquals(loaded.telemetry.hashUserIds, false)
  }

  test("reportsEveryProblemNotJustTheFirst") {
    val found =
      problems(load(List(ConfigFixtures.fixture("multiple-errors.yaml")), policy = UrlPolicy.Strict))

    assertEquals(
      found.map(_.key).sorted,
      List("kui.gateway.services.cluster.url", "kui.server.port", "kui.telemetry.logFormat")
    )
  }

  test("rejectsUnknownKeys") {
    val found = problems(load(List(ConfigFixtures.fixture("unknown-key.yaml"))))

    assertEquals(found.map(_.key), List("kui.server.prot"))
    assert(found.head.problem.contains("not a KUI configuration key"), found.head.problem)
    // A typo-suggestion feature is explicitly out of scope: naming the key is the whole promise.
    assert(!found.head.problem.contains("did you mean"), found.head.problem)
  }

  test("devInsecureCookiesCanBeSetInAFileAndNotOnlyInTheEnvironment") {
    // It was decoded but missing from the list of recognised keys, so `--kui.server....` and
    // `KUI_SERVER_DEVINSECURECOOKIES` worked while the same setting in a YAML file was refused as a
    // typo. That asymmetry is invisible until someone writes it in the file that documents it --
    // which is exactly what the Compose development environment does (INFRA-002).
    val file = ConfigFixtures.yaml(
      """kui:
        |  server:
        |    devInsecureCookies: true
        |""".stripMargin
    )

    val loaded = load(List(file)).fold(errors => fail(errors.render), identity)

    assertEquals(loaded.gateway.devInsecureCookies, true)
  }

  test("anEmptyListIsAcceptedWhereItsElementsAreKnown") {
    // The walk that finds unknown keys stops at an empty container, so `origins: []` arrives as
    // the path `kui.gateway.cors.origins` rather than as any element under it. Declaring only
    // `origins.*` therefore rejected an empty allow-list -- which is a legitimate setting, and the
    // one the shipped Compose file uses, so the gateway refused to start with its own defaults.
    val file = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    cors:
        |      enabled: false
        |      origins: []
        |""".stripMargin
    )

    val loaded = load(List(file)).fold(errors => fail(errors.render), identity)

    assertEquals(loaded.gateway.cors, CorsConfig(enabled = false, Nil))
  }

  /** Empty sections, one per shape the model has: a map of services, a list of signing keys, and a whole
    * block whose only key the operator commented out. None of them supplies a value, so none of them can be a
    * wrong value -- and the shipped `deployment/compose/kui.yaml` tells the operator in a comment that
    * `services` is empty in the all-in-one deployment, so this is not a hypothetical shape.
    */
  private val emptySections = Map(
    "an empty map of services" -> """kui:
      |  gateway:
      |    services: {}
      |""".stripMargin,
    "an empty list of signing keys" -> """kui:
      |  gateway:
      |    principalKeys: []
      |""".stripMargin,
    "an empty telemetry block" -> """kui:
      |  telemetry: {}
      |""".stripMargin,
    "an empty server block" -> """kui:
      |  server: {}
      |""".stripMargin,
    "an empty cors block" -> """kui:
      |  gateway:
      |    cors: {}
      |""".stripMargin
  )

  emptySections.foreach { case (description, contents) =>
    test(s"$description is accepted rather than reported as an unknown key") {
      val loaded =
        load(List(ConfigFixtures.yaml(contents))).fold(errors => fail(errors.render), identity)

      assertEquals(loaded.gateway.services, Map.empty)
      assertEquals(loaded.gateway.principalKeys, Nil)
    }
  }

  test("a section that holds a value rather than keys is still an unknown key") {
    // The relaxation above is for containers that supply nothing. A scalar where a section belongs
    // is a real mistake and must still be named.
    val found = problems(load(List(ConfigFixtures.yaml("kui:\n  telemetry: 7\n"))))

    assertEquals(found.map(_.key), List("kui.telemetry"))
  }

  test("a signing key written as a named child is reported, not silently dropped") {
    // An indentation slip turns the list `- kid: k1` into the map `k1:`. Those children used to be
    // filtered out for not being numbers, leaving an empty key list from a file with a key plainly
    // written in it: the cluster service refuses to start saying no signing keys are configured,
    // while the operator is looking straight at one.
    val file = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    principalKeys:
        |      first:
        |        kid: "k1"
        |        key: "s3cret"
        |""".stripMargin
    )

    val found = problems(load(List(file)))

    assertEquals(found.map(_.key), List("kui.gateway.principalKeys.first"))
    assert(found.head.problem.contains("is not a list entry"), found.head.problem)
    assert(!found.head.render.contains("s3cret"), found.head.render)
  }

  test("a YAML syntax error never echoes the line it choked on") {
    // The parser's own message ends with the offending source line. That happens before anything is
    // decoded, so nothing is a `Secret` yet and the redaction that protects every other error path
    // cannot apply -- an unclosed quote on the signing-key line would print the key to stderr and
    // into `docker logs`. Only the parser's first line, which names the position, is reported.
    val file = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    principalKeys:
        |      - kid: "k1"
        |        key: "TOPSECRETVALUE
        |""".stripMargin
    )

    val rendered = problems(load(List(file))).map(_.render).mkString("\n")

    assert(!rendered.contains("TOPSECRETVALUE"), rendered)
    assert(rendered.contains("is not valid YAML"), rendered)
  }

  test("the placeholder sections for M1 and M6 are accepted but read no keys") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: prod
        |      bootstrapServers: "kafka:9092"
        |  rbac:
        |    roles: []
        |""".stripMargin
    )

    assert(load(List(file)).isRight, load(List(file)).left.map(_.render).merge.toString)
  }

  test("secretValuesAreRedactedInProblemMessages") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    principalKeys:
        |      - kid: "k1"
        |        key: ""
        |""".stripMargin
    )

    val found = problems(load(List(file)))
    val rendered = found.map(_.render).mkString("\n")

    assertEquals(found.map(_.key), List("kui.gateway.principalKeys.0.key"))
    assert(rendered.contains("***"), rendered)
  }

  test("urlCredentialsInConfigDiagnosticsAreRedactedAcrossUrlFields") {
    val secret1 = "gw-url-secret-111"
    val secret2 = "otlp-url-secret-222"
    val secret3 = "sr-url-secret-333"
    val file = ConfigFixtures.yaml(
      s"""kui:
         |  gateway:
         |    services:
         |      cluster:
         |        url: "http://alice:$secret1@cluster.example.com:8080"
         |  telemetry:
         |    otlpEndpoint: "ftp://bob:$secret2@otel.example.com:4317"
         |  clusters:
         |    - name: prod
         |      bootstrapServers: "kafka:9092"
         |      schemaRegistry:
         |        url: "https://carol:$secret3@registry.example.com:8081"
         |""".stripMargin
    )

    val rendered = problems(load(List(file), policy = UrlPolicy.Strict)).map(_.render).mkString("\n")

    assert(!rendered.contains(secret1), rendered)
    assert(!rendered.contains(secret2), rendered)
    assert(!rendered.contains(secret3), rendered)
    assert(!rendered.contains("alice:"), rendered)
    assert(!rendered.contains("bob:"), rendered)
    assert(!rendered.contains("carol:"), rendered)
    assert(rendered.contains("://***@cluster.example.com:8080"), rendered)
    assert(rendered.contains("://***@otel.example.com:4317"), rendered)
    assert(rendered.contains("://***@registry.example.com:8081"), rendered)
  }

  test("a file: secret reference that cannot be read never prints the file's contents") {
    val secretFile = ConfigFixtures.yaml("hunter2-DO-NOT-LEAK")
    val file = ConfigFixtures.yaml(
      s"""kui:
         |  gateway:
         |    principalKeys:
         |      - kid: "k1"
         |        key: "file:${secretFile.toString}/not-a-directory"
         |""".stripMargin
    )

    val rendered = problems(load(List(file))).map(_.render).mkString("\n")

    assert(!rendered.contains("hunter2-DO-NOT-LEAK"), rendered)
    assert(rendered.contains("could not be read"), rendered)
  }

  test("a file: secret reference that can be read produces the secret") {
    val secretFile = ConfigFixtures.yaml("hunter2-DO-NOT-LEAK")
    val file = ConfigFixtures.yaml(
      s"""kui:
         |  gateway:
         |    principalKeys:
         |      - kid: "k1"
         |        key: "file:${secretFile.toString}"
         |""".stripMargin
    )

    val loaded = load(List(file)).fold(errors => fail(errors.render), identity)
    assertEquals(loaded.gateway.principalKeys.head.key.value, "hunter2-DO-NOT-LEAK")
    assertEquals(loaded.gateway.principalKeys.head.key.toString, "Secret(***)")
  }

  test("an env: secret reference reads the environment") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    principalKeys:
        |      - kid: "k1"
        |        key: "env:KUI_SIGNING_KEY"
        |""".stripMargin
    )

    val loaded = load(List(file), env = Map("KUI_SIGNING_KEY" -> "from-the-environment"))
      .fold(errors => fail(errors.render), identity)

    assertEquals(loaded.gateway.principalKeys.head.key.value, "from-the-environment")
  }

  test("an authentication type KUI does not have is still refused, and lists the ones it does") {
    // This used to refuse everything but `disabled` and point at M6. The identity service is that
    // milestone: `form` and `oidc` are now real, and the check is that an unrecognised word is still
    // a startup error rather than a mode that silently becomes no authentication at all.
    val file = ConfigFixtures.yaml("kui:\n  auth:\n    type: oauth2\n")
    val found = problems(load(List(file)))

    assertEquals(found.map(_.key), List("kui.auth.type"))
    assert(found.head.problem.contains("disabled, form, oidc"), found.head.problem)
  }

  test("a cors origin list containing '*' is refused at load time") {
    val file = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    cors:
        |      enabled: true
        |      origins: ["*"]
        |""".stripMargin
    )

    val found = problems(load(List(file)))
    assertEquals(found.map(_.key), List("kui.gateway.cors.origins"))
  }

  test("cors origins enforce strict RFC 6454 http(s) origins and redact embedded credentials") {
    val validFile = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    cors:
        |      enabled: true
        |      origins:
        |        - "https://console.example.com"
        |        - "http://localhost:3000"
        |        - "https://console.example.com:8443"
        |        - "http://[::1]:8080"
        |        - "HTTPS://INTERNAL.EXAMPLE.COM"
        |""".stripMargin
    )
    val loaded = load(List(validFile)).fold(errors => fail(errors.render), identity)
    assertEquals(
      loaded.gateway.cors.origins,
      List(
        "https://console.example.com",
        "http://localhost:3000",
        "https://console.example.com:8443",
        "http://[::1]:8080",
        "HTTPS://INTERNAL.EXAMPLE.COM"
      )
    )

    val secret = "cors-origin-secret-42"
    val invalidOrigins = List(
      "*",
      "null",
      "NULL",
      "Null",
      "https://console.example.com/",
      "https://console.example.com/app",
      "https://console.example.com?a=1",
      "https://console.example.com#frag",
      "https://*.example.com",
      "ftp://console.example.com",
      "https://console.example.com:0",
      "https://console.example.com:65536",
      "https://console.example.com:",
      s"http://user:$secret@console.example.com",
      s"https://user:$secret@*.example.com"
    )
    invalidOrigins.foreach { origin =>
      val file = ConfigFixtures.yaml(
        s"""kui:
           |  gateway:
           |    cors:
           |      enabled: true
           |      origins: ["$origin"]
           |""".stripMargin
      )
      val found = problems(load(List(file)))
      assertEquals(found.map(_.key), List("kui.gateway.cors.origins"), clue = origin)
      val rendered = found.map(_.render).mkString("\n")
      assert(!rendered.contains(secret), s"CORS origin diagnostic leaked secret: $rendered")
    }
  }

  test("server.basePath accepts clean path prefixes and refuses delimiters, controls, and dot segments") {
    List("/", "/kui", "/kui/", "kui/admin", "/kui/v1.0_beta~1-rc").foreach { valid =>
      val file = ConfigFixtures.yaml(
        s"""kui:
           |  server:
           |    basePath: "$valid"
           |""".stripMargin
      )
      val loaded = load(List(file)).fold(errors => fail(s"$valid failed: ${errors.render}"), identity)
      assertEquals(loaded.server.basePath, valid)
    }

    List(
      "",
      "   ",
      " /kui",
      "/kui ",
      "/kui/a b",
      "/kui\r\nSet-Cookie: x=1",
      "/kui\tadmin",
      "/kui;SameSite=None",
      "/kui?x=1",
      "/kui#frag",
      "/kui\\admin",
      "/kui%2fadmin",
      "/.",
      "/kui/.",
      "/..",
      "/kui/../admin",
      "..",
      "/kui/<script>"
    ).foreach { invalid =>
      val found = problems(load(Nil, env = Map("KUI_SERVER_BASEPATH" -> invalid)))
      assertEquals(found.map(_.key), List("kui.server.basePath"), clue = invalid)
    }
  }

  test("devInsecureCookies=true is refused for https OIDC redirectUri with accurate source attribution") {
    val oidcHttps =
      """kui:
        |  auth:
        |    type: oidc
        |    oidc:
        |      issuer: https://accounts.example.com
        |      clientId: kui
        |      clientSecret: "env:KUI_OIDC_SECRET"
        |      redirectUri: https://kui.example.com/api/v1/auth/oidc/callback
        |  rbac:
        |    allowUnrestrictedWhenEmpty: true
        |""".stripMargin
    val env = Map("KUI_OIDC_SECRET" -> "s3cret")

    val fileWithFlag = ConfigFixtures.yaml(
      s"""$oidcHttps
         |  server:
         |    devInsecureCookies: true
         |""".stripMargin
    )
    val fromFile = problems(load(List(fileWithFlag), env = env))
    assertEquals(fromFile.map(_.key), List("kui.server.devInsecureCookies"))
    assertEquals(fromFile.head.source, ConfigSourceName.File(fileWithFlag.toString))

    val baseFile = ConfigFixtures.yaml(oidcHttps)
    val fromEnv = problems(load(List(baseFile), env = env + ("KUI_SERVER_DEVINSECURECOOKIES" -> "true")))
    assertEquals(fromEnv.map(_.key), List("kui.server.devInsecureCookies"))
    assertEquals(fromEnv.head.source, ConfigSourceName.Env)

    val fromCli = problems(
      KuiConfigSource
        .loadFrom[IO](
          List("--kui.server.devInsecureCookies=true"),
          List(baseFile),
          env,
          UrlPolicy.Dev
        )
        .unsafeRunSync()
    )
    assertEquals(fromCli.map(_.key), List("kui.server.devInsecureCookies"))
    assertEquals(fromCli.head.source, ConfigSourceName.Cli)
  }

  test("an upstream service without a url is a named, required-key problem") {
    val file = ConfigFixtures.yaml(
      "kui:\n  gateway:\n    services:\n      cluster:\n        timeout: \"3s\"\n"
    )

    val found = problems(load(List(file)))
    assertEquals(found.map(_.key), List("kui.gateway.services.cluster.url"))
    assert(found.head.problem.contains("is required"), found.head.problem)
  }

  test("every problem names its source, so the operator knows which layer to edit") {
    val file = ConfigFixtures.yaml("kui:\n  server:\n    port: 0\n")

    val fromFile = problems(load(List(file))).head
    assert(fromFile.source.isInstanceOf[ConfigSourceName.File], fromFile.render)

    val fromEnv = problems(load(Nil, env = Map("KUI_SERVER_PORT" -> "0"))).head
    assertEquals(fromEnv.source, ConfigSourceName.Env)
  }

  test("a YAML file that does not parse fails the load with the file named") {
    val file = ConfigFixtures.yaml("kui:\n  server:\n  port: [unclosed\n")
    val found = problems(load(List(file)))

    assert(found.exists(_.source.isInstanceOf[ConfigSourceName.File]), found.map(_.render).mkString)
  }

  test("the rendered report is one line per problem, in key order") {
    val rendered = load(List(ConfigFixtures.fixture("multiple-errors.yaml")), policy = UrlPolicy.Strict).swap
      .map(_.render)
      .getOrElse(fail("expected a failure"))

    val lines = rendered.linesIterator.toList
    assertEquals(lines.size, 3)
    assertEquals(lines.map(_.takeWhile(_ != ':')), lines.map(_.takeWhile(_ != ':')).sorted)
  }

  test(
    "secret resolution failures accumulate alongside unrelated section errors and keep source attribution"
  ) {
    val file = ConfigFixtures.yaml(
      """kui:
        |  server:
        |    port: not-a-port
        |  gateway:
        |    principalKeys:
        |      - kid: "k1"
        |        key: "env:MISSING_GATEWAY_KEY"
        |  streaming:
        |    cursorKey: "env:MISSING_CURSOR_KEY"
        |  auth:
        |    type: form
        |    users:
        |      - name: ada
        |        passwordHash: "env:MISSING_ADA_HASH"
        |  store:
        |    kafka:
        |      bootstrapServers: "kafka-1:9092"
        |      security:
        |        protocol: SASL_SSL
        |        mechanism: PLAIN
        |        username: kui
        |        password: "env:MISSING_STORE_PW"
        |    encryptionKey: "env:MISSING_ENC_KEY"
        |""".stripMargin
    )

    val found = problems(load(List(file)))
    val expectedSource = ConfigSourceName.File(file.toString)
    val byKey = found.map(p => p.key -> p).toMap

    assertEquals(
      found.map(_.key).sorted,
      List(
        "kui.auth.users.0.passwordHash",
        "kui.gateway.principalKeys.0.key",
        "kui.server.port",
        "kui.store.encryptionKey",
        "kui.store.kafka.security.password",
        "kui.streaming.cursorKey"
      )
    )
    List(
      "kui.auth.users.0.passwordHash",
      "kui.gateway.principalKeys.0.key",
      "kui.store.encryptionKey",
      "kui.store.kafka.security.password",
      "kui.streaming.cursorKey"
    ).foreach { key =>
      assertEquals(byKey(key).source, expectedSource, clue = key)
    }
  }

  test("secret resolution failures from env and cli layers report Env and Cli sources") {
    val fromEnv = problems(
      KuiConfigSource
        .loadFrom[IO](Nil, Nil, Map("KUI_STREAMING_CURSORKEY" -> "env:MISSING_FROM_ENV"), UrlPolicy.Dev)
        .unsafeRunSync()
    )
    assertEquals(fromEnv.map(p => (p.key, p.source)), List(("kui.streaming.cursorKey", ConfigSourceName.Env)))

    val fromCli = problems(
      KuiConfigSource
        .loadFrom[IO](
          List("--kui.streaming.cursorKey=env:MISSING_FROM_CLI"),
          Nil,
          Map.empty,
          UrlPolicy.Dev
        )
        .unsafeRunSync()
    )
    assertEquals(fromCli.map(p => (p.key, p.source)), List(("kui.streaming.cursorKey", ConfigSourceName.Cli)))
  }

  test("cors enabled=true requires at least one explicit origin while disabled allows empty origins") {
    val omittedOriginsFile = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    cors:
        |      enabled: true
        |""".stripMargin
    )
    val omittedProblems = problems(load(List(omittedOriginsFile)))
    assertEquals(omittedProblems.map(_.key), List("kui.gateway.cors.origins"))
    assertEquals(omittedProblems.head.source, ConfigSourceName.File(omittedOriginsFile.toString))

    val emptyOriginsFile = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    cors:
        |      enabled: true
        |      origins: []
        |""".stripMargin
    )
    val emptyProblems = problems(load(List(emptyOriginsFile)))
    assertEquals(emptyProblems.map(_.key), List("kui.gateway.cors.origins"))
    assertEquals(emptyProblems.head.source, ConfigSourceName.File(emptyOriginsFile.toString))

    val fromEnv = problems(
      load(Nil, env = Map("KUI_GATEWAY_CORS_ENABLED" -> "true", "KUI_GATEWAY_CORS_ORIGINS" -> " , "))
    )
    assertEquals(fromEnv.map(_.key), List("kui.gateway.cors.origins"))
    assertEquals(fromEnv.head.source, ConfigSourceName.Env)

    val enabledFromCli = problems(
      KuiConfigSource
        .loadFrom[IO](List("--kui.gateway.cors.enabled=true"), Nil, Map.empty, UrlPolicy.Dev)
        .unsafeRunSync()
    )
    assertEquals(enabledFromCli.map(_.key), List("kui.gateway.cors.origins"))
    assertEquals(enabledFromCli.head.source, ConfigSourceName.Cli)

    // Invalid boolean on enabled must not emit a phantom cross-field error on origins.
    val badBool = problems(load(Nil, env = Map("KUI_GATEWAY_CORS_ENABLED" -> "maybe")))
    assertEquals(badBool.map(_.key), List("kui.gateway.cors.enabled"))

    // Disabled CORS with omitted or empty origins remains valid.
    val disabledOmitted =
      load(List(ConfigFixtures.yaml("kui:\n  gateway:\n    cors:\n      enabled: false\n")))
        .fold(errors => fail(errors.render), identity)
    assertEquals(disabledOmitted.gateway.cors, CorsConfig(enabled = false, Nil))
  }

  test("principalKeys rejects negative, non-canonical, non-zero-start, and gapped indices") {
    val cliNegative = problems(
      KuiConfigSource
        .loadFrom[IO](
          List(
            "--kui.gateway.principalKeys.-1.kid=k1",
            "--kui.gateway.principalKeys.-1.key=neg-secret-canary"
          ),
          Nil,
          Map.empty,
          UrlPolicy.Dev
        )
        .unsafeRunSync()
    )
    assertEquals(cliNegative.map(_.key), List("kui.gateway.principalKeys.-1"))
    assertEquals(cliNegative.head.source, ConfigSourceName.Cli)
    assert(!cliNegative.head.render.contains("neg-secret-canary"), cliNegative.head.render)

    val envNegative = problems(
      load(
        Nil,
        env = Map(
          "KUI_GATEWAY_PRINCIPALKEYS__1_KID" -> "k1",
          "KUI_GATEWAY_PRINCIPALKEYS__1_KEY" -> "env-neg-secret-canary"
        )
      )
    )
    assertEquals(envNegative.map(_.key), List("kui.gateway.principalKeys.-1"))
    assertEquals(envNegative.head.source, ConfigSourceName.Env)
    assert(!envNegative.head.render.contains("env-neg-secret-canary"), envNegative.head.render)

    val envNonZeroStart = problems(
      load(
        Nil,
        env = Map(
          "KUI_GATEWAY_PRINCIPALKEYS_1_KID" -> "k1",
          "KUI_GATEWAY_PRINCIPALKEYS_1_KEY" -> "secret-1"
        )
      )
    )
    assertEquals(envNonZeroStart.map(_.key), List("kui.gateway.principalKeys.1"))
    assert(envNonZeroStart.head.problem.contains("numbered from 0"), envNonZeroStart.head.problem)

    val cliGapped = problems(
      KuiConfigSource
        .loadFrom[IO](
          List(
            "--kui.gateway.principalKeys.0.kid=k0",
            "--kui.gateway.principalKeys.0.key=secret-0",
            "--kui.gateway.principalKeys.2.kid=k2",
            "--kui.gateway.principalKeys.2.key=secret-2"
          ),
          Nil,
          Map.empty,
          UrlPolicy.Dev
        )
        .unsafeRunSync()
    )
    assertEquals(cliGapped.map(_.key), List("kui.gateway.principalKeys.2"))
    assert(cliGapped.head.problem.contains("2 follows 0"), cliGapped.head.problem)

    val cliLeadingZero = problems(
      KuiConfigSource
        .loadFrom[IO](
          List(
            "--kui.gateway.principalKeys.01.kid=k1",
            "--kui.gateway.principalKeys.01.key=secret-01"
          ),
          Nil,
          Map.empty,
          UrlPolicy.Dev
        )
        .unsafeRunSync()
    )
    assertEquals(cliLeadingZero.map(_.key), List("kui.gateway.principalKeys.01"))

    // Dense 0-based keys via env still load cleanly in index order.
    val denseLoaded = load(
      Nil,
      env = Map(
        "KUI_GATEWAY_PRINCIPALKEYS_0_KID" -> "k0",
        "KUI_GATEWAY_PRINCIPALKEYS_0_KEY" -> "secret-0",
        "KUI_GATEWAY_PRINCIPALKEYS_1_KID" -> "k1",
        "KUI_GATEWAY_PRINCIPALKEYS_1_KEY" -> "secret-1"
      )
    ).fold(errors => fail(errors.render), identity)
    assertEquals(denseLoaded.gateway.principalKeys.map(_.kid), List("k0", "k1"))
  }

  test(
    "upstream base-URL decoders reject query strings and fragments while metrics scrape targets allow queries"
  ) {
    val badSuffixes = List("?token=abc", "?", "#section", "#")

    badSuffixes.foreach { suffix =>
      val file = ConfigFixtures.yaml(
        s"""kui:
           |  gateway:
           |    services:
           |      cluster:
           |        url: "https://cluster.example.com/api$suffix"
           |  clusterProfiles:
           |    url: "https://profiles.example.com/base$suffix"
           |  telemetry:
           |    otlpEndpoint: "https://otel.example.com:4318/v1$suffix"
           |  clusters:
           |    - name: prod
           |      bootstrapServers: "kafka:9092"
           |      schemaRegistry:
           |        url: "https://sr-1.example.com,https://sr-2.example.com/sr$suffix"
           |      connect:
           |        - url: "https://connect.example.com:8083$suffix"
           |      ksql:
           |        url: "https://ksql.example.com:8088$suffix"
           |""".stripMargin
      )

      List(UrlPolicy.Strict, UrlPolicy.Dev).foreach { policy =>
        val found = problems(load(List(file), policy = policy))
        assertEquals(
          found.map(_.key).sorted,
          List(
            "kui.clusterProfiles.url",
            "kui.clusters.0.connect.0.url",
            "kui.clusters.0.ksql.url",
            "kui.clusters.0.schemaRegistry.url",
            "kui.gateway.services.cluster.url",
            "kui.telemetry.otlpEndpoint"
          ),
          clue = s"$policy $suffix"
        )
      }
    }

    // Clean base URLs with path prefixes and Prometheus exposition scrape targets with query params succeed.
    val validFile = ConfigFixtures.yaml(
      """kui:
        |  gateway:
        |    services:
        |      cluster:
        |        url: "https://cluster.example.com/api"
        |  clusterProfiles:
        |    url: "https://profiles.example.com/base"
        |  telemetry:
        |    otlpEndpoint: "https://otel.example.com:4318/v1"
        |  metrics:
        |    sources:
        |      prod:
        |        url: "https://metrics.example.com:9404/metrics?format=prometheus"
        |        kind: prometheus
        |  clusters:
        |    - name: prod
        |      bootstrapServers: "kafka:9092"
        |      schemaRegistry:
        |        url: "https://sr-1.example.com/sr,https://sr-2.example.com/sr"
        |      connect:
        |        - url: "https://connect.example.com:8083/connect"
        |      ksql:
        |        url: "https://ksql.example.com:8088/ksql"
        |""".stripMargin
    )
    assert(load(List(validFile), policy = UrlPolicy.Strict).isRight)
    assert(SafeUrl.from("https://example.com/path?a=1#frag", UrlPolicy.Strict).isRight)
  }

  test("non-numeric YAML map keys on list-shaped sections fail closed instead of dropping rules") {
    val rbacMapFile = ConfigFixtures.yaml(
      """kui:
        |  rbac:
        |    roles:
        |      developers:
        |        name: developers
        |        clusters: [local]
        |        subjects:
        |          - provider: FORM
        |            kind: group
        |            value: devs
        |        permissions:
        |          - resource: TOPIC
        |            value: ".*"
        |            actions: [VIEW]
        |    defaultRole:
        |      permissions:
        |        readonly:
        |          resource: TOPIC
        |          value: ".*"
        |          actions: [VIEW]
        |""".stripMargin
    )
    val rbacProblems = problems(load(List(rbacMapFile)))
    assertEquals(
      rbacProblems.map(p => (p.key, p.source)).sortBy(_._1),
      List(
        ("kui.rbac.defaultRole.permissions.readonly", ConfigSourceName.File(rbacMapFile.toString)),
        ("kui.rbac.roles.developers", ConfigSourceName.File(rbacMapFile.toString))
      )
    )

    val rbacNestedMapFile = ConfigFixtures.yaml(
      """kui:
        |  rbac:
        |    roles:
        |      - name: developers
        |        clusters: [local]
        |        subjects:
        |          devs:
        |            provider: FORM
        |            kind: group
        |            value: devs
        |        permissions:
        |          topics:
        |            resource: TOPIC
        |            value: ".*"
        |            actions: [VIEW]
        |""".stripMargin
    )
    val rbacNestedKeys = problems(load(List(rbacNestedMapFile))).map(_.key).toSet
    assert(rbacNestedKeys.contains("kui.rbac.roles.0.subjects.devs"), rbacNestedKeys.toString)
    assert(rbacNestedKeys.contains("kui.rbac.roles.0.permissions.topics"), rbacNestedKeys.toString)

    val maskingAndEcosystemFile = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    - name: prod
        |      bootstrapServers: "kafka:9092"
        |      masking:
        |        pii:
        |          kind: remove
        |          fields: [ssn]
        |      serde:
        |        patterns:
        |          orders:
        |            serde: String
        |            topicValuesPattern: "orders.*"
        |      connect:
        |        primary:
        |          url: "http://connect:8083"
        |""".stripMargin
    )
    val clusterListProblems = problems(load(List(maskingAndEcosystemFile)))
    assertEquals(
      clusterListProblems.map(p => (p.key, p.source)).sortBy(_._1),
      List(
        ("kui.clusters.0.connect.primary", ConfigSourceName.File(maskingAndEcosystemFile.toString)),
        ("kui.clusters.0.masking.pii", ConfigSourceName.File(maskingAndEcosystemFile.toString)),
        ("kui.clusters.0.serde.patterns.orders", ConfigSourceName.File(maskingAndEcosystemFile.toString))
      )
    )

    val clustersAndUsersMapFile = ConfigFixtures.yaml(
      """kui:
        |  clusters:
        |    prod:
        |      name: prod
        |      bootstrapServers: "kafka:9092"
        |  auth:
        |    users:
        |      admin:
        |        name: admin
        |        passwordHash: "top-secret-hash-canary"
        |""".stripMargin
    )
    val topProblems = problems(load(List(clustersAndUsersMapFile)))
    assertEquals(
      topProblems.map(p => (p.key, p.source)).sortBy(_._1),
      List(
        ("kui.auth.users.admin", ConfigSourceName.File(clustersAndUsersMapFile.toString)),
        ("kui.clusters.prod", ConfigSourceName.File(clustersAndUsersMapFile.toString))
      )
    )
    assert(!topProblems.map(_.render).mkString("\n").contains("top-secret-hash-canary"))
  }

  test("negative and leading-zero list indices from CLI and env are rejected across all list sections") {
    val cliProblems = problems(
      KuiConfigSource
        .loadFrom[IO](
          List(
            "--kui.clusters.-1.name=neg",
            "--kui.clusters.-1.bootstrapServers=broker:9092",
            "--kui.clusters.0.name=ok",
            "--kui.clusters.0.bootstrapServers=broker:9092",
            "--kui.clusters.0.masking.-1.kind=remove",
            "--kui.clusters.0.masking.01.kind=remove",
            "--kui.clusters.0.connect.-1.url=http://connect:8083",
            "--kui.auth.users.-1.name=ada",
            "--kui.auth.users.-1.passwordHash=cli-hash-canary",
            "--kui.rbac.roles.01.name=devs"
          ),
          Nil,
          Map.empty,
          UrlPolicy.Dev
        )
        .unsafeRunSync()
    )
    assertEquals(
      cliProblems.map(p => (p.key, p.source)).sortBy(_._1),
      List(
        ("kui.auth.users.-1", ConfigSourceName.Cli),
        ("kui.clusters.-1", ConfigSourceName.Cli),
        ("kui.clusters.0.connect.-1", ConfigSourceName.Cli),
        ("kui.clusters.0.masking.-1", ConfigSourceName.Cli),
        ("kui.clusters.0.masking.01", ConfigSourceName.Cli),
        ("kui.rbac.roles.01", ConfigSourceName.Cli)
      )
    )
    assert(!cliProblems.map(_.render).mkString("\n").contains("cli-hash-canary"))

    val envProblems = problems(
      load(
        Nil,
        env = Map(
          "KUI_CLUSTERS__1_NAME" -> "neg",
          "KUI_CLUSTERS_0_NAME" -> "ok",
          "KUI_CLUSTERS_0_BOOTSTRAPSERVERS" -> "broker:9092",
          "KUI_CLUSTERS_0_MASKING_01_KIND" -> "remove",
          "KUI_CLUSTERS_0_CONNECT_01_URL" -> "http://connect:8083",
          "KUI_AUTH_USERS_01_NAME" -> "ada",
          "KUI_AUTH_USERS_01_PASSWORDHASH" -> "env-hash-canary",
          "KUI_RBAC_ROLES_01_NAME" -> "devs",
          "KUI_RBAC_ROLES__1_NAME" -> "neg-role"
        )
      )
    )
    assertEquals(
      envProblems.map(p => (p.key, p.source)).sortBy(_._1),
      List(
        ("kui.auth.users.01", ConfigSourceName.Env),
        ("kui.clusters.-1", ConfigSourceName.Env),
        ("kui.clusters.0.connect.01", ConfigSourceName.Env),
        ("kui.clusters.0.masking.01", ConfigSourceName.Env),
        ("kui.rbac.roles.-1", ConfigSourceName.Env),
        ("kui.rbac.roles.01", ConfigSourceName.Env)
      )
    )
    assert(!envProblems.map(_.render).mkString("\n").contains("env-hash-canary"))
  }

  test("config file reader rejects missing, non-regular, and oversized files while allowing symlinks") {
    val dir = Files.createTempDirectory("kui-config-validation")
    dir.toFile.deleteOnExit()

    // Missing file preserves the "could not be read" diagnostic.
    val missing = dir.resolve("does-not-exist.yaml")
    val missingProblems = problems(load(List(missing)))
    assertEquals(missingProblems.map(_.key), List("kui"))
    assertEquals(missingProblems.head.source, ConfigSourceName.File(missing.toString))
    assert(missingProblems.head.problem.contains("could not be read"), missingProblems.head.problem)

    // Directory is rejected immediately as not a regular file.
    val dirProblems = problems(load(List(dir)))
    assertEquals(dirProblems.map(_.key), List("kui"))
    assertEquals(dirProblems.head.source, ConfigSourceName.File(dir.toString))
    assert(dirProblems.head.problem.contains("not a regular file"), dirProblems.head.problem)

    // Special device nodes (e.g. /dev/zero) are rejected immediately without hanging or OOM.
    val devZero = Path.of("/dev/zero")
    if Files.exists(devZero) then {
      val devProblems = problems(load(List(devZero)))
      assertEquals(devProblems.map(_.key), List("kui"))
      assertEquals(devProblems.head.source, ConfigSourceName.File(devZero.toString))
      assert(devProblems.head.problem.contains("not a regular file"), devProblems.head.problem)
    }

    // Symlink to a regular YAML file (Kubernetes ConfigMap mount pattern) loads cleanly.
    val target = dir.resolve("backing.yaml")
    target.toFile.deleteOnExit()
    val _ = Files.writeString(target, "kui:\n  server:\n    port: 9095\n", StandardCharsets.UTF_8)
    val link = dir.resolve("mounted.yaml")
    link.toFile.deleteOnExit()
    val _ = Files.createSymbolicLink(link, target)
    val symlinkLoaded = load(List(link)).fold(errors => fail(errors.render), identity)
    assertEquals(symlinkLoaded.server.port.value, 9095)

    // Oversized regular file (> MaxConfigFileBytes) fails cleanly without echoing file contents.
    val canary = "oversized-config-secret-canary-12345"
    val oversized = dir.resolve("oversized.yaml")
    oversized.toFile.deleteOnExit()
    val payload = new Array[Byte](ConfigLayers.MaxConfigFileBytes + 1)
    java.util.Arrays.fill(payload, ' '.toByte)
    val prefix = s"# $canary\nkui:\n  server:\n    port: 9090\n".getBytes(StandardCharsets.UTF_8)
    System.arraycopy(prefix, 0, payload, 0, prefix.length)
    val _ = Files.write(oversized, payload)
    val oversizedProblems = problems(load(List(oversized)))
    assertEquals(oversizedProblems.map(_.key), List("kui"))
    assertEquals(oversizedProblems.head.source, ConfigSourceName.File(oversized.toString))
    assert(
      oversizedProblems.head.problem.contains(ConfigLayers.MaxConfigFileBytes.toString),
      oversizedProblems.head.problem
    )
    assert(!oversizedProblems.map(_.render).mkString("\n").contains(canary))
  }
}
