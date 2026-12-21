package kui.tools

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import munit.FunSuite

/** Direct coverage for [[GeneratorCli]] argument parsing, path confinement, and deterministic I/O failure
  * propagation.
  */
final class GeneratorCliSuite extends FunSuite {

  private val defaultTarget: Path = Paths.get("docs/api/default.md")

  private def withTempDirs[A](body: (Path, Path) => A): A = {
    val parent = Files.createTempDirectory("kui-generator-cli-test-")
    val root = Files.createDirectory(parent.resolve("workspace"))
    val outside = Files.createDirectory(parent.resolve("outside"))
    try body(root, outside)
    finally {
      val stream = Files.walk(parent)
      try
        stream.sorted(java.util.Comparator.reverseOrder()).forEach { p =>
          val _ = Files.deleteIfExists(p)
        }
      finally stream.close()
    }
  }

  test("parseArgs accepts default, target, --check in either order, and rejects empty/invalid/extra args") {
    assertEquals(
      GeneratorCli.parseArgs(Array.empty, defaultTarget),
      Right(GeneratorCli.ParsedArgs(defaultTarget, checkOnly = false))
    )
    assertEquals(
      GeneratorCli.parseArgs(Array("--check"), defaultTarget),
      Right(GeneratorCli.ParsedArgs(defaultTarget, checkOnly = true))
    )
    assertEquals(
      GeneratorCli.parseArgs(Array("--check", "custom/out.md"), defaultTarget),
      Right(GeneratorCli.ParsedArgs(Paths.get("custom/out.md"), checkOnly = true))
    )
    assertEquals(
      GeneratorCli.parseArgs(Array("custom/out.md", "--check"), defaultTarget),
      Right(GeneratorCli.ParsedArgs(Paths.get("custom/out.md"), checkOnly = true))
    )

    assertEquals(GeneratorCli.parseArgs(Array(""), defaultTarget), Left("target path must not be empty"))
    assert(
      GeneratorCli.parseArgs(Array("--unknown"), defaultTarget).left.exists(_.contains("unknown option"))
    )
    assert(
      GeneratorCli.parseArgs(Array("a.md", "b.md"), defaultTarget).left.exists(_.contains("unexpected extra"))
    )
    assert(
      GeneratorCli.parseArgs(Array("bad\u0000path"), defaultTarget).left.exists(_.contains("invalid target"))
    )
  }

  test(
    "confineTarget normalizes symlinked roots and rejects non-existent roots, root itself, and directories"
  ) {
    withTempDirs { (root, outside) =>
      // Non-existent workspace root fails cleanly.
      val missingRoot = root.resolve("does-not-exist")
      assert(
        GeneratorCli
          .confineTarget(Paths.get("out.md"), missingRoot)
          .left
          .exists(_.contains("cannot resolve workspace root"))
      )

      // Symlinked workspace root normalizes targets to the real workspace root.
      val linkedRoot = Files.createSymbolicLink(outside.resolve("workspace-link"), root)
      val realRoot = root.toRealPath()
      assertEquals(
        GeneratorCli.confineTarget(Paths.get("nested/file.md"), linkedRoot),
        Right(realRoot.resolve("nested/file.md"))
      )
      assertEquals(
        GeneratorCli.confineTarget(linkedRoot.resolve("nested/file.md"), linkedRoot),
        Right(realRoot.resolve("nested/file.md"))
      )

      // Naming the workspace root itself is refused.
      assert(
        GeneratorCli
          .confineTarget(Paths.get("."), root)
          .left
          .exists(_.contains("strictly inside"))
      )

      // Naming an existing directory is refused.
      val existingDir = Files.createDirectories(root.resolve("docs/api"))
      assert(
        GeneratorCli
          .confineTarget(existingDir, root)
          .left
          .exists(_.contains("target is a directory"))
      )

      // A regular file blocking an ancestor directory is refused.
      val blockingFile = Files.writeString(root.resolve("blocker"), "not a dir", StandardCharsets.UTF_8)
      assert(
        GeneratorCli
          .confineTarget(blockingFile.resolve("child.md"), root)
          .left
          .exists(_.contains("escapes workspace root"))
      )
    }
  }

  test("readUtf8Either returns None for absent files and directories and Some for regular files") {
    withTempDirs { (root, _) =>
      assertEquals(GeneratorCli.readUtf8Either(root.resolve("absent.txt")), Right(None))
      val dir = Files.createDirectory(root.resolve("dir"))
      assertEquals(GeneratorCli.readUtf8Either(dir), Right(None))

      val regular = Files.writeString(root.resolve("ok.txt"), "hello-utf8-λ", StandardCharsets.UTF_8)
      assertEquals(GeneratorCli.readUtf8Either(regular), Right(Some("hello-utf8-λ")))
    }
  }

  test("writeUtf8 creates parent directories inside root and refuses escaping or directory targets") {
    withTempDirs { (root, outside) =>
      val target = Paths.get("nested/sub/out.txt")
      assertEquals(GeneratorCli.writeUtf8(target, root, "payload-λ"), Right(()))
      assertEquals(Files.readString(root.resolve(target), StandardCharsets.UTF_8), "payload-λ")

      assert(
        GeneratorCli
          .writeUtf8(outside.resolve("escape.txt"), root, "nope")
          .left
          .exists(_.contains("escapes workspace root"))
      )
      assert(!Files.exists(outside.resolve("escape.txt")))

      val existingDir = Files.createDirectory(root.resolve("existing-dir"))
      assert(
        GeneratorCli
          .writeUtf8(existingDir, root, "nope")
          .left
          .exists(_.contains("target is a directory"))
      )
    }
  }

  test("run propagates deterministic write failures when parent path becomes blocked by a regular file") {
    withTempDirs { (root, outside) =>
      val target = root.resolve("blocked-dir/output.txt")
      val result = GeneratorCli.run[Either[String, String]](
        args = Array(target.toString),
        root = root,
        defaultTarget = defaultTarget,
        decide = (_, _, _) => {
          // Simulate a regular file blocking parent directory creation right before writeConfinedUtf8.
          val _ = Files.writeString(root.resolve("blocked-dir"), "blocker", StandardCharsets.UTF_8)
          Right("generated-content")
        },
        writeOf = _.toOption,
        onError = Left(_)
      )

      assert(
        result.left.exists(_.contains("failed to write")),
        s"expected write failure when parent is a regular file, got $result"
      )

      // Also verify the post-mkdir symlink guard inside writeConfinedUtf8.
      val outsideTarget = Files.writeString(outside.resolve("victim.txt"), "safe", StandardCharsets.UTF_8)
      val raceTarget = root.resolve("race-dir/out.txt")
      val symlinkRaceResult = GeneratorCli.run[Either[String, String]](
        args = Array(raceTarget.toString),
        root = root,
        defaultTarget = defaultTarget,
        decide = (_, _, _) => {
          val _ = Files.createDirectories(raceTarget.getParent)
          val _ = Files.createSymbolicLink(raceTarget, outsideTarget)
          Right("overwrite-attempt")
        },
        writeOf = _.toOption,
        onError = Left(_)
      )

      assert(
        symlinkRaceResult.left.exists(_.contains("escapes workspace root")),
        s"expected symlink refusal, got $symlinkRaceResult"
      )
      assertEquals(Files.readString(outsideTarget, StandardCharsets.UTF_8), "safe")
    }
  }
}
