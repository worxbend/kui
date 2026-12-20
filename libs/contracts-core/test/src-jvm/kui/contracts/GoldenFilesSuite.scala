package kui.contracts

import java.nio.file.{Files, Paths}

import scala.io.Source
import scala.jdk.CollectionConverters.*
import scala.util.Using

import munit.FunSuite

/** That every golden constant is exactly the file committed beside it, and no orphaned golden file sits on
  * disk without a constant asserting it.
  *
  * The constants exist because a Scala.js suite cannot read a file (`GoldenDocuments` explains why), and a
  * duplicated contract is only safe if something checks the copies against each other. This is that check,
  * and it is JVM-only because it is the half that touches a filesystem.
  */
final class GoldenFilesSuite extends FunSuite {

  private val registered: List[(String, String)] =
    GoldenDocuments.all ++ kui.contracts.cluster.ClusterGoldenDocuments.all ++
      kui.contracts.topic.TopicGoldenDocuments.all ++
      kui.contracts.message.MessageGoldenDocuments.all

  private def read(name: String): String =
    Using
      .resource(Option(getClass.getResourceAsStream(s"/golden/$name")).getOrElse {
        fail(s"golden/$name is missing from the test resources")
      })(stream => Source.fromInputStream(stream, "UTF-8").mkString)
      .stripLineEnd

  registered.foreach { document =>
    test(s"${document._1} on disk matches the constant the cross-platform suites assert") {
      assertNoDiff(read(document._1), document._2)
    }
  }

  test("golden/ test resources contain no orphaned or duplicate JSON documents") {
    val registeredNames = registered.map(_._1)
    assertEquals(registeredNames.distinct.size, registeredNames.size, "duplicate golden document entries")

    val goldenUrl = Option(getClass.getResource("/golden")).getOrElse {
      fail("/golden resource directory is missing from test classpath")
    }
    val goldenDir = Paths.get(goldenUrl.toURI)
    val onDisk = Using.resource(Files.list(goldenDir)) { stream =>
      stream
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .map(_.getFileName.toString)
        .filter(_.endsWith(".json"))
        .toSet
    }

    assert(onDisk.nonEmpty, "expected at least one golden .json file on disk")
    assertEquals(
      onDisk,
      registeredNames.toSet,
      s"mismatch between golden/*.json on disk and registered GoldenDocuments.all sets"
    )
  }
}
