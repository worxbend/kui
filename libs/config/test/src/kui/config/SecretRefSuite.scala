package kui.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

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

  test("fromFileRejectsEmptyPathDirectoryDeviceAndOversizedFilesWhileAllowingSymlinks") {
    // Empty file: reference must fail cleanly rather than opening the working directory.
    List(SecretRef.parse("file:"), SecretRef.parse("file:   "), SecretRef.FromFile("  ")).foreach { ref =>
      assertEquals(
        SecretRef.resolve[IO](ref, Map.empty).unsafeRunSync(),
        Left("references a file with an empty path")
      )
    }

    // Directories are rejected without reading.
    val dir = Files.createTempDirectory("kui-secretref-dir")
    dir.toFile.deleteOnExit()
    SecretRef.resolve[IO](SecretRef.FromFile(dir.toString), Map.empty).unsafeRunSync() match {
      case Left(reason) =>
        assert(reason.contains(dir.toString), reason)
        assert(reason.contains("not a regular file"), reason)
      case Right(_) => fail("directory must not resolve as a file secret")
    }

    // Non-regular device nodes (e.g. /dev/zero) must fail immediately rather than hanging/exhausting memory.
    val devZero = Path.of("/dev/zero")
    if Files.exists(devZero) then
      SecretRef.resolve[IO](SecretRef.FromFile(devZero.toString), Map.empty).unsafeRunSync() match {
        case Left(reason) =>
          assert(reason.contains("not a regular file"), reason)
        case Right(_) => fail("/dev/zero must not resolve as a file secret")
      }

    // Symlink to a regular file (Kubernetes Secret mount pattern) resolves normally.
    val backing = Files.createTempFile("kui-secretref-target", ".txt")
    backing.toFile.deleteOnExit()
    val _ = Files.writeString(backing, s"  $canary\n", StandardCharsets.UTF_8)
    val link = dir.resolve("mounted-secret")
    link.toFile.deleteOnExit()
    val _ = Files.createSymbolicLink(link, backing)
    assertEquals(
      SecretRef.resolve[IO](SecretRef.FromFile(link.toString), Map.empty).unsafeRunSync(),
      Right(Secret(canary))
    )

    // Oversized regular file is rejected cleanly without echoing any file contents.
    val oversized = Files.createTempFile("kui-secretref-oversized", ".txt")
    oversized.toFile.deleteOnExit()
    val payload = new Array[Byte](SecretRef.MaxFileBytes + 1)
    java.util.Arrays.fill(payload, 'A'.toByte)
    val prefix = canary.getBytes(StandardCharsets.UTF_8)
    System.arraycopy(prefix, 0, payload, 0, prefix.length)
    val _ = Files.write(oversized, payload)
    SecretRef.resolve[IO](SecretRef.FromFile(oversized.toString), Map.empty).unsafeRunSync() match {
      case Left(reason) =>
        assert(reason.contains(oversized.toString), reason)
        assert(reason.contains(SecretRef.MaxFileBytes.toString), reason)
        assert(!reason.contains(canary), s"oversized error leaked secret contents: $reason")
      case Right(_) => fail("oversized secret file must be rejected")
    }
  }
}
