package kui.config

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import kui.kernel.Secret
import kui.kernel.cluster.{ClusterSecurity, TlsConfig}
import kui.testkit.KuiSuite

/** Verifies that `SecretRef.Literal` never leaks cleartext secrets through `toString`, either directly or
  * when nested inside public configuration draft types.
  */
final class SecretRefSuite extends KuiSuite {

  private val canary = "super-secret-literal-canary-98765"

  test("literalToStringRedactsSecretWhileEnvAndFileKeepTheirNames") {
    val literal = SecretRef.Literal(canary)
    val fromEnv = SecretRef.FromEnv("KUI_SIGNING_KEY")
    val fromFile = SecretRef.FromFile("/run/secrets/kui-signing-key")

    assertEquals(literal.toString, s"SecretRef.Literal(${Secret.Redacted})")
    assert(!literal.toString.contains(canary), literal.toString)
    assertEquals(fromEnv.toString, "SecretRef.FromEnv(KUI_SIGNING_KEY)")
    assertEquals(fromFile.toString, "SecretRef.FromFile(/run/secrets/kui-signing-key)")
    assertEquals(literal.describe, "a literal value")
    assertEquals(fromEnv.describe, "environment variable KUI_SIGNING_KEY")
    assertEquals(fromFile.describe, "file /run/secrets/kui-signing-key")
  }

  test("parseResolveEqualityAndUnapplyArePreserved") {
    assertEquals(SecretRef.parse(canary), SecretRef.Literal(canary))
    assertEquals(SecretRef.parse("env:KUI_KEY"), SecretRef.FromEnv("KUI_KEY"))
    assertEquals(SecretRef.parse("file:/etc/kui/key"), SecretRef.FromFile("/etc/kui/key"))

    val extracted = SecretRef.Literal(canary) match {
      case SecretRef.Literal(v) => v
      case other => fail(s"expected Literal, got $other")
    }
    assertEquals(extracted, canary)
    assertEquals(
      SecretRef.resolve[IO](SecretRef.Literal(canary), Map.empty).unsafeRunSync(),
      Right(Secret(canary))
    )
  }

  test("enclosingPublicDraftTypesDoNotLeakLiteralSecretsInToString") {
    val userDraft = AuthConfigSection.UserDraft(
      name = "ada",
      passwordHash = SecretRef.Literal(canary),
      groups = Set("admins"),
      mustChangePassword = false
    )
    val oidcDraft = AuthConfigSection.OidcDraft(
      issuer = "https://idp.example.com",
      clientId = "kui",
      clientSecret = SecretRef.Literal(canary),
      redirectUri = "https://kui.example.com/callback",
      scopes = List("openid"),
      usernameClaim = "sub",
      groupsClaim = None,
      label = "Example"
    )
    val authDraft = AuthConfigSection.Draft(
      authType = AuthType.Oidc,
      users = List(userDraft),
      oidc = Some(oidcDraft)
    )
    val securityDraft = ClusterSecurityConfig.ClusterSecurityDraft(
      secretRefs = Map("kui.clusters.0.security.password" -> SecretRef.Literal(canary)),
      assemble = _ => ClusterSecurity.Plaintext
    )
    val tlsDraft = ClusterSecurityConfig.TlsDraft(
      secretRefs = Map("kui.clusters.0.security.ssl.keystore.password" -> SecretRef.Literal(canary)),
      assemble = _ => TlsConfig(None, None, verifyHostname = true, None, None)
    )

    List(
      userDraft.toString,
      oidcDraft.toString,
      authDraft.toString,
      securityDraft.toString,
      tlsDraft.toString
    ).foreach { rendered =>
      assert(!rendered.contains(canary), s"draft toString leaked literal secret: $rendered")
      assert(rendered.contains(Secret.Redacted), s"expected redacted marker in: $rendered")
    }
  }

  test("clusterSecurityAndAuthResolvePreserveLookupSourceAndRetainTwoArgCompatibility") {
    val lookup: ConfigReader.Lookup =
      key => Some(ConfigSourceName.File("/etc/kui.yaml") -> s"env:MISSING_$key")
    val securityDraft = ClusterSecurityConfig.ClusterSecurityDraft(
      secretRefs = Map("kui.clusters.0.security.password" -> SecretRef.FromEnv("MISSING_CLUSTER_PW")),
      assemble = _ => ClusterSecurity.Plaintext
    )
    val authDraft = AuthConfigSection.Draft(
      authType = AuthType.Oidc,
      users = List(AuthConfigSection.UserDraft("ada", SecretRef.FromEnv("MISSING_HASH"), Set.empty, false)),
      oidc = Some(
        AuthConfigSection.OidcDraft(
          issuer = "https://idp.example.com",
          clientId = "kui",
          clientSecret = SecretRef.FromEnv("MISSING_OIDC"),
          redirectUri = "https://kui.example.com/callback",
          scopes = List("openid"),
          usernameClaim = "sub",
          groupsClaim = None,
          label = "Example"
        )
      )
    )

    val secDefault = ClusterSecurityConfig.resolve[IO](securityDraft, Map.empty).unsafeRunSync()
    assertEquals(secDefault.swap.toOption.map(_.head.source), Some(ConfigSourceName.Default))

    val secAttributed = ClusterSecurityConfig.resolve[IO](securityDraft, Map.empty, lookup).unsafeRunSync()
    assertEquals(
      secAttributed.swap.toOption.map(_.head.source),
      Some(ConfigSourceName.File("/etc/kui.yaml"))
    )

    val authDefault = AuthConfigSection.resolve[IO](authDraft, Map.empty).unsafeRunSync()
    assertEquals(
      authDefault.swap.toOption.map(_.toList.map(_.source)),
      Some(List(ConfigSourceName.Default, ConfigSourceName.Default))
    )

    val authAttributed = AuthConfigSection.resolve[IO](authDraft, Map.empty, lookup).unsafeRunSync()
    assertEquals(
      authAttributed.swap.toOption.map(_.toList.map(p => (p.key, p.source))),
      Some(
        List(
          ("kui.auth.users.0.passwordHash", ConfigSourceName.File("/etc/kui.yaml")),
          ("kui.auth.oidc.clientSecret", ConfigSourceName.File("/etc/kui.yaml"))
        )
      )
    )
  }
}
