package kui.config.store

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.io.Source
import scala.util.Using

import cats.effect.IO
import io.circe.Json
import io.circe.parser.parse
import org.typelevel.log4cats.{LoggerFactory, SelfAwareStructuredLogger, StructuredLogger}

/** Reads a committed golden file out of `libs/config/test/resources/store` and parses it.
  *
  * Golden files are compared as parsed JSON rather than as text. Comparing text would make the suite fail on
  * a trailing newline or a reordered field, which is noise; comparing parsed JSON fails on exactly the thing
  * that matters, which is a changed format.
  */
object StoreFixtures {

  def golden(name: String): Json = {
    val text = read(s"/store/$name")
    parse(text).fold(failure => sys.error(s"/store/$name is not valid JSON: ${failure.message}"), identity)
  }

  /** Copies the committed `filestore` fixtures out of the classpath into a real directory.
    *
    * `FileConfigStore` takes a `java.nio.file.Path`, because that is what an operator mounts, and a classpath
    * resource is not one. Copying the fixtures is the smallest bridge, and it keeps them visible in the
    * repository next to the suite that reads them.
    */
  def fileStoreRoot(files: List[String] = defaultFileStore): Path = {
    val root = Files.createTempDirectory("kui-filestore")
    root.toFile.deleteOnExit()
    files.foreach { relative =>
      val target = root.resolve(relative)
      val _ = Files.createDirectories(target.getParent)
      write(target, read(s"/store/filestore/$relative"))
    }
    root
  }

  val defaultFileStore: List[String] =
    List("cluster/local.json", "cluster/broken.json", "settings/global.json")

  /** Writes an extra file into an existing root, for the cases where an inline document is clearer than
    * another committed fixture.
    */
  def writeInto(root: Path, relative: String, contents: String): Unit = {
    val target = root.resolve(relative)
    val _ = Files.createDirectories(target.getParent)
    write(target, contents)
  }

  /** Wraps a `StructuredLogger[IO]` (such as `FakeStructuredLogger[IO]`) as a `LoggerFactory[IO]` so store
    * suites share one adapter instead of duplicating the 20+ `SelfAwareStructuredLogger` forwarding methods.
    */
  def loggerFactory(logger: StructuredLogger[IO]): LoggerFactory[IO] = {
    val selfAware: SelfAwareStructuredLogger[IO] = new SelfAwareStructuredLogger[IO] {
      def isTraceEnabled: IO[Boolean] = IO.pure(true)
      def isDebugEnabled: IO[Boolean] = IO.pure(true)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)

      def trace(message: => String): IO[Unit] = logger.trace(message)
      def debug(message: => String): IO[Unit] = logger.debug(message)
      def info(message: => String): IO[Unit] = logger.info(message)
      def warn(message: => String): IO[Unit] = logger.warn(message)
      def error(message: => String): IO[Unit] = logger.error(message)

      def trace(t: Throwable)(message: => String): IO[Unit] = logger.trace(t)(message)
      def debug(t: Throwable)(message: => String): IO[Unit] = logger.debug(t)(message)
      def info(t: Throwable)(message: => String): IO[Unit] = logger.info(t)(message)
      def warn(t: Throwable)(message: => String): IO[Unit] = logger.warn(t)(message)
      def error(t: Throwable)(message: => String): IO[Unit] = logger.error(t)(message)

      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = logger.trace(ctx)(message)
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = logger.debug(ctx)(message)
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = logger.info(ctx)(message)
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = logger.warn(ctx)(message)
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = logger.error(ctx)(message)

      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.trace(ctx, t)(message)
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.debug(ctx, t)(message)
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.info(ctx, t)(message)
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.warn(ctx, t)(message)
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.error(ctx, t)(message)
    }

    new LoggerFactory[IO] {
      def getLoggerFromName(name: String): SelfAwareStructuredLogger[IO] = selfAware
      def fromName(name: String): IO[SelfAwareStructuredLogger[IO]] = IO.pure(selfAware)
    }
  }

  /** A structured logger whose every log method executes `action` (raising an `IO` error or throwing
    * synchronously) so store logging-isolation tests can verify non-fatal isolation uniformly.
    */
  def failingLogger(action: => IO[Unit]): SelfAwareStructuredLogger[IO] =
    new SelfAwareStructuredLogger[IO] {
      def isTraceEnabled: IO[Boolean] = IO.pure(true)
      def isDebugEnabled: IO[Boolean] = IO.pure(true)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)

      def trace(message: => String): IO[Unit] = action
      def debug(message: => String): IO[Unit] = action
      def info(message: => String): IO[Unit] = action
      def warn(message: => String): IO[Unit] = action
      def error(message: => String): IO[Unit] = action

      def trace(t: Throwable)(message: => String): IO[Unit] = action
      def debug(t: Throwable)(message: => String): IO[Unit] = action
      def info(t: Throwable)(message: => String): IO[Unit] = action
      def warn(t: Throwable)(message: => String): IO[Unit] = action
      def error(t: Throwable)(message: => String): IO[Unit] = action

      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = action
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = action
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = action
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = action
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = action

      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = action
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = action
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = action
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = action
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = action
    }

  def failingLoggerFactory(action: => IO[Unit]): LoggerFactory[IO] =
    loggerFactory(failingLogger(action))

  private def read(resource: String): String =
    Using.resource(
      Option(getClass.getResourceAsStream(resource))
        .getOrElse(sys.error(s"$resource is missing from the test resources"))
    )(stream => Source.fromInputStream(stream, "UTF-8").mkString)

  private def write(target: Path, contents: String): Unit = {
    val _ = Files.write(target, contents.getBytes(StandardCharsets.UTF_8))
    target.toFile.deleteOnExit()
  }
}
