package kui.tools

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path, Paths}

import scala.annotation.tailrec
import scala.util.Try

/** Shared CLI argument parsing and workspace-confined filesystem helpers for code/doc generators. */
private[tools] object GeneratorCli {

  final case class ParsedArgs(target: Path, checkOnly: Boolean)

  /** Strictly parses CLI arguments into an optional single target path and optional `--check` flag.
    *
    * Unknown flags (such as a misspelled `--chek`) and unexpected extra positional arguments are rejected so
    * CI check invocations can never silently fall back into write mode.
    */
  def parseArgs(args: Array[String], defaultTarget: Path): Either[String, ParsedArgs] = {
    @tailrec
    def loop(index: Int, target: Option[Path], checkOnly: Boolean): Either[String, ParsedArgs] =
      if index >= args.length then Right(ParsedArgs(target.getOrElse(defaultTarget), checkOnly))
      else {
        val arg = args(index)
        if arg == "--check" then loop(index + 1, target, checkOnly = true)
        else if arg.startsWith("-") then
          Left(s"unknown option '$arg' (expected optional target path and/or --check)")
        else if arg.isEmpty then Left("target path must not be empty")
        else
          target match {
            case Some(_) =>
              Left(s"unexpected extra argument '$arg' (expected at most one target path)")
            case None =>
              Try(Paths.get(arg)).toEither.left
                .map(err => s"invalid target path '$arg': ${err.getMessage}") match {
                case Left(problem) => Left(problem)
                case Right(path) => loop(index + 1, Some(path), checkOnly)
              }
          }
      }

    loop(0, None, checkOnly = false)
  }

  /** Confines `target` inside `root.toRealPath()`, refusing path traversal, symlinked targets, and any
    * existing ancestor whose real path escapes the workspace root.
    */
  def confineTarget(target: Path, root: Path): Either[String, Path] =
    for {
      realRoot <- Try(root.toAbsolutePath.normalize.toRealPath()).toEither.left.map(err =>
        s"cannot resolve workspace root '$root': ${err.getMessage}"
      )
      normalizedRoot = root.toAbsolutePath.normalize
      normalizedTarget = normalizedRoot.resolve(target).normalize
      underRealRoot <-
        if normalizedTarget.startsWith(realRoot) then Right(normalizedTarget)
        else if normalizedTarget.startsWith(normalizedRoot) then
          Right(realRoot.resolve(normalizedRoot.relativize(normalizedTarget)).normalize)
        else Left(s"refused target path '$target': escapes workspace root '$realRoot'")
      _ <- Either.cond(
        underRealRoot.startsWith(realRoot) && underRealRoot != realRoot,
        (),
        s"refused target path '$target': must name a file strictly inside '$realRoot'"
      )
      _ <- Either.cond(
        !Files.isSymbolicLink(underRealRoot),
        (),
        s"refused target path '$target': target must not be a symbolic link"
      )
      _ <-
        if Files.exists(underRealRoot, LinkOption.NOFOLLOW_LINKS) then
          for {
            _ <- Either.cond(
              !Files.isDirectory(underRealRoot, LinkOption.NOFOLLOW_LINKS),
              (),
              s"refused target path '$target': target is a directory"
            )
            realTarget <- Try(underRealRoot.toRealPath()).toEither.left
              .map(err => s"refused target path '$target': cannot resolve real path (${err.getMessage})")
            _ <- Either.cond(
              realTarget.startsWith(realRoot) && realTarget != realRoot,
              (),
              s"refused target path '$target': real path escapes workspace root '$realRoot'"
            )
          } yield ()
        else Right(())
      ancestor <- nearestExistingAncestor(underRealRoot)
        .toRight(s"refused target path '$target': no existing ancestor directory")
      realAncestor <- Try(ancestor.toRealPath()).toEither.left.map(err =>
        s"refused target path '$target': cannot resolve ancestor '$ancestor' (${err.getMessage})"
      )
      _ <- Either.cond(
        realAncestor.startsWith(realRoot) && Files.isDirectory(realAncestor),
        (),
        s"refused target path '$target': ancestor escapes workspace root '$realRoot'"
      )
    } yield underRealRoot

  def readUtf8(confinedTarget: Path): Option[String] =
    Option.when(
      Files.exists(confinedTarget, LinkOption.NOFOLLOW_LINKS) &&
        Files.isRegularFile(confinedTarget, LinkOption.NOFOLLOW_LINKS)
    )(new String(Files.readAllBytes(confinedTarget), StandardCharsets.UTF_8))

  def writeUtf8(target: Path, root: Path, content: String): Either[String, Unit] =
    confineTarget(target, root).flatMap { confined =>
      Try {
        val realRoot = root.toAbsolutePath.normalize.toRealPath()
        Option(confined.getParent).foreach { parent =>
          val _ = Files.createDirectories(parent)
        }
        val parentSafe = Option(confined.getParent).forall(p => p.toRealPath().startsWith(realRoot))
        if !parentSafe || Files.isSymbolicLink(confined) then
          Left(s"refused target path '$target': escapes workspace root '$realRoot'")
        else {
          val _ = Files.write(confined, content.getBytes(StandardCharsets.UTF_8))
          Right(())
        }
      }.toEither.left
        .map(err => s"failed to write '$target': ${err.getMessage}")
        .flatten
    }

  private def nearestExistingAncestor(path: Path): Option[Path] = {
    @tailrec
    def loop(current: Option[Path]): Option[Path] =
      current match {
        case None => None
        case some @ Some(candidate) =>
          if Files.exists(candidate, LinkOption.NOFOLLOW_LINKS) then some
          else loop(Option(candidate.getParent))
      }

    loop(Option(path.getParent))
  }
}
