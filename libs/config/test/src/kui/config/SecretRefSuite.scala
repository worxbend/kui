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
}
