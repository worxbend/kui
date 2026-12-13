package kui.schema.contract

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*
import scala.util.Using

import io.circe.Json
import io.circe.parser.parse
import munit.FunSuite

/** The committed golden directory itself: which files are in it, and that each is what its encoder renders.
  *
  * JVM-only for the reason the other contract modules' twins are: it reads the repository filesystem directly
  * so an unreferenced golden file or a missing file fails the build loudly.
  */
final class GoldenFilesSuite extends FunSuite {

  private val goldenDirectory = "services/schema/contract/test/resources/golden"

  private lazy val golden: Path =
    Iterator
      .iterate(Option(Path.of("").toAbsolutePath))(_.flatMap(path => Option(path.getParent)))
      .takeWhile(_.isDefined)
      .flatten
      .find(candidate => Files.exists(candidate.resolve("build.mill")))
      .map(_.resolve(goldenDirectory))
      .getOrElse(fail("no build.mill above the working directory, so the repository root is not findable"))

  private lazy val committed: List[String] =
    Using.resource(Files.list(golden))(files =>
      files.iterator.asScala.map(_.getFileName.toString).filter(_.endsWith(".json")).toList.sorted
    )

  test("every committed document has a case, and every case has a committed document") {
    assertEquals(committed, SchemaDocuments.all.map(_._1).sorted)
  }

  test("each committed document is what its encoder renders") {
    SchemaDocuments.all.foreach { (name, encoded) =>
      val file = golden.resolve(name)

      assert(Files.exists(file), s"$goldenDirectory/$name is named by a case and is not committed")

      val onDisk = parse(Files.readString(file))
        .fold(failure => fail(s"$name is not JSON: ${failure.message}"), identity)

      assertNoDiff(onDisk.spaces2, encoded.spaces2)
    }
  }

  test("explicit nulls survive on disk for unenriched subject summaries and unknown registered versions") {
    val unenriched = parse(Files.readString(golden.resolve("subject-summary-unenriched.json")))
      .fold(failure => fail(s"subject-summary-unenriched.json is not JSON: ${failure.message}"), identity)
    assertEquals(unenriched.hcursor.downField("format").focus, Some(Json.Null))
    assertEquals(unenriched.hcursor.downField("versionCount").focus, Some(Json.Null))
    assertEquals(unenriched.hcursor.downField("compatibility").focus, Some(Json.Null))

    val unknownVersion = parse(Files.readString(golden.resolve("registered-version-unknown.json")))
      .fold(failure => fail(s"registered-version-unknown.json is not JSON: ${failure.message}"), identity)
    assertEquals(unknownVersion.hcursor.downField("version").focus, Some(Json.Null))
  }
}
