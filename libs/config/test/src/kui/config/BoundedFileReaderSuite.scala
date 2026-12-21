package kui.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import kui.testkit.KuiSuite

/** Direct unit coverage of [[BoundedFileReader.readUtf8]] across missing files, directories, symlinks, exact
  * bounds, and oversized files.
  */
final class BoundedFileReaderSuite extends KuiSuite {

  test("readsRegularFileAndSymlinkUpToExactByteBound") {
    val dir = Files.createTempDirectory("kui-bounded-reader")
    dir.toFile.deleteOnExit()
    val content = "café-secret-payload"
    val byteLength = content.getBytes(StandardCharsets.UTF_8).length.toLong

    val file = dir.resolve("value.txt")
    file.toFile.deleteOnExit()
    val _ = Files.writeString(file, content, StandardCharsets.UTF_8)

    val link = dir.resolve("linked.txt")
    link.toFile.deleteOnExit()
    val _ = Files.createSymbolicLink(link, file)

    assertEquals(BoundedFileReader.readUtf8(file, byteLength), Right(content))
    assertEquals(BoundedFileReader.readUtf8(link, byteLength), Right(content))
    assertEquals(
      BoundedFileReader.readUtf8(file, byteLength - 1L),
      Left(BoundedFileReader.Failure.TooLarge(Some(byteLength), byteLength - 1L))
    )
  }

  test("distinguishesNotFoundDanglingSymlinkAndNotRegularFile") {
    val dir = Files.createTempDirectory("kui-bounded-reader-err")
    dir.toFile.deleteOnExit()

    assertEquals(
      BoundedFileReader.readUtf8(dir.resolve("absent.txt"), 1024L),
      Left(BoundedFileReader.Failure.NotFound)
    )

    val dangling = dir.resolve("dangling.txt")
    dangling.toFile.deleteOnExit()
    val _ = Files.createSymbolicLink(dangling, dir.resolve("missing-target.txt"))
    assertEquals(
      BoundedFileReader.readUtf8(dangling, 1024L),
      Left(BoundedFileReader.Failure.NotFound)
    )

    assertEquals(
      BoundedFileReader.readUtf8(dir, 1024L),
      Left(BoundedFileReader.Failure.NotRegularFile)
    )

    val devZero = Path.of("/dev/zero")
    if Files.exists(devZero) then
      assertEquals(
        BoundedFileReader.readUtf8(devZero, 1024L),
        Left(BoundedFileReader.Failure.NotRegularFile)
      )
  }
}
