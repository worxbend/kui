package kui.http

import java.nio.file.{Files, Path}
import java.util.Comparator
import java.util.concurrent.atomic.AtomicBoolean

import munit.FunSuite

/** Unit tests for [[OpenApiDocumentFile]]'s write and `--check` gate helpers. */
final class OpenApiDocumentFileSuite extends FunSuite {

  private def withTempDir[A](body: Path => A): A = {
    val dir = Files.createTempDirectory("kui-openapi-doc-file")
    try body(dir)
    finally {
      val stream = Files.walk(dir)
      try
        stream.sorted(Comparator.reverseOrder()).forEach { path =>
          val _ = Files.deleteIfExists(path)
        }
      finally stream.close()
    }
  }

  test("write mode creates missing parent directories, writes the file, and returns the wrote message") {
    withTempDir { dir =>
      val target = dir.resolve("nested/api/openapi.json")
      val content = """{"openapi":"3.1.0","info":{"title":"topic"}}"""

      val result = OpenApiDocumentFile.execute(
        target = target,
        expected = content,
        check = false,
        module = "services.topic.api"
      )

      assertEquals(result, Right(Some(s"wrote $target")))
      assert(Files.isRegularFile(target))
      assertEquals(Files.readString(target), content)
    }
  }

  test("--check passes silently when the file matches expected contents") {
    withTempDir { dir =>
      val target = dir.resolve("openapi.json")
      val content = """{"openapi":"3.1.0"}"""
      val _ = Files.writeString(target, content)

      val result = OpenApiDocumentFile.run(
        args = Array(target.toString, "--check"),
        module = "services.topic.api",
        render = content
      )

      assertEquals(result, Right(None))
      assertEquals(Files.readString(target), content)
    }
  }

  test("--check fails with exit code 1 naming ./mill <module>.openApi when the file is missing") {
    withTempDir { dir =>
      val target = dir.resolve("missing/openapi.json")
      val module = "services.cluster.api"

      val result = OpenApiDocumentFile.run(
        args = Array(target.toString, "--check"),
        module = module,
        render = """{"openapi":"3.1.0"}"""
      )

      assertEquals(
        result,
        Left((1, s"$target does not exist; run ./mill $module.openApi"))
      )
    }
  }

  test("--check fails with exit code 1 naming ./mill <module>.openApi when the file is stale") {
    withTempDir { dir =>
      val target = dir.resolve("openapi.json")
      val module = "services.schema.api"
      val _ = Files.writeString(target, """{"openapi":"3.0.0"}""")

      val result = OpenApiDocumentFile.run(
        args = Array(target.toString, "--check"),
        module = module,
        render = """{"openapi":"3.1.0"}"""
      )

      assertEquals(
        result,
        Left(
          (
            1,
            s"$target is out of date with the endpoints it is generated from; " +
              s"run ./mill $module.openApi and commit the result"
          )
        )
      )
    }
  }

  test("run fails with exit code 2 and does not evaluate render when path argument is missing") {
    val rendered = new AtomicBoolean(false)
    val result = OpenApiDocumentFile.run(
      args = Array.empty[String],
      module = "services.topic.api",
      render = {
        rendered.set(true)
        "{}"
      }
    )

    assertEquals(result, Left((2, OpenApiDocumentFile.UsageMessage)))
    assert(!rendered.get(), "render must not be evaluated when usage fails before path resolution")
  }

  test("run writes when --check is absent") {
    withTempDir { dir =>
      val target = dir.resolve("out/openapi.json")
      val content = """{"paths":{}}"""

      val result = OpenApiDocumentFile.run(
        args = Array(target.toString),
        module = "services.gateway.api",
        render = content
      )

      assertEquals(result, Right(Some(s"wrote $target")))
      assertEquals(Files.readString(target), content)
    }
  }
}
