package kui.tools

import java.nio.file.{Path, Paths}

import kui.kernel.error.ErrorCode

/** Writes -- or, with `--check`, verifies -- the TypeScript constants the browser shares with the server.
  *
  * The same two modes, for the same reason, as [[ErrorCodeDocMain]]: one rendering decides both, so a file
  * that passes the check is exactly the file a regeneration would produce, and "somebody forgot to
  * regenerate" becomes a build failure rather than a review comment.
  *
  * ==Why the decisions are values and `main` is four lines==
  *
  * Everything below used to be inside `main`, which reads a real path, writes a real file and calls
  * `sys.exit`. No case can drive any of that, so every branch was ungated: on 2026-09-07 the refusal
  * `case Left(problem) => println(...); sys.exit(1)` was changed to `case Left(_) => ()` and
  * `./mill tools.errorCodes.test` stayed at 291/291 with `./mill frontend.apiConstants --check` green -- the
  * generator would have written nothing, said nothing and exited zero on the one input it exists to refuse.
  * The seam is [[decide]]: it takes the rendering and a reader of the target file and answers what to print
  * and what to exit with, so a case can put it in each of the four states. `main` does the two things a case
  * cannot -- touch the filesystem and end the process -- and decides nothing.
  */
object BrowserConstantsMain {

  private val defaultTarget: Path =
    Paths.get("frontend", "packages", "api", "src", "constants.generated.ts")

  /** What one run has decided: the line to print, the file to write if any, and the exit status. */
  final case class Outcome(message: String, write: Option[String], status: Int)

  /** The whole decision, over values a case can supply.
    *
    * @param target
    *   the path the message names; nothing is read through it here
    * @param checkOnly
    *   `--check` was passed, so a disagreement is a failure rather than something to overwrite
    * @param rendered
    *   what [[BrowserConstants.render]] answered -- `Left` is the one thing a regeneration cannot repair
    * @param committed
    *   the committed file's content, or `None` when there is no such file
    */
  def decide(
      target: Path,
      checkOnly: Boolean,
      rendered: Either[String, String],
      committed: => Option[String]
  ): Outcome =
    rendered match {
      // `render` answers `Left` for the one thing a regeneration cannot repair: an RBAC vocabulary whose
      // connector fallback no longer matches by name, which would emit a list the browser's evaluator reads
      // as a mapping. Both modes fail on it, because writing that file is worse than not writing it.
      case Left(problem) =>
        Outcome(s"$target was not generated: $problem", None, 1)

      case Right(expected) if !checkOnly =>
        Outcome(s"wrote $target (${ErrorCode.values.length} codes)", Some(expected), 0)

      case Right(expected) =>
        committed match {
          case None =>
            Outcome(s"$target does not exist; run ./mill frontend.apiConstants", None, 1)
          case Some(actual) if actual == expected =>
            Outcome(s"$target is up to date (${ErrorCode.values.length} codes)", None, 0)
          case Some(_) =>
            Outcome(
              s"$target is out of date: the ErrorCode enum or a shared header name has changed since it " +
                "was generated.\nRun ./mill frontend.apiConstants and commit the result.",
              None,
              1
            )
        }
    }

  /** The one decision `main` had left: whether this outcome ends the process, and with what.
    *
    * `if outcome.status != 0 then sys.exit(outcome.status)` was the last line of `main`, so it was reachable
    * by no case: changing `!= 0` to `< 0` left `./mill frontend.apiConstants --check` at `234/234 SUCCESS`
    * while it printed *"is out of date"* over a genuinely stale committed file, and the CI step that exists
    * to catch a forgotten regeneration would have passed it. [[decide]] was already a seam and the mutation
    * was not in [[decide]] -- it was in the two characters that translate a decision into an exit status,
    * which is why the fix is another value and not another case over the same function.
    *
    * `None` means the process ends normally. A `Some` is the status `sys.exit` is called with, and `main` may
    * do nothing else with it.
    */
  private[tools] def exitStatus(outcome: Outcome): Option[Int] =
    Option.when(outcome.status != 0)(outcome.status)

  private[tools] def run(args: Array[String], root: Path): Outcome =
    GeneratorCli.parseArgs(args, defaultTarget) match {
      case Left(problem) => Outcome(problem, None, 1)
      case Right(parsed) =>
        GeneratorCli.confineTarget(parsed.target, root) match {
          case Left(problem) => Outcome(problem, None, 1)
          case Right(confined) =>
            val outcome = decide(
              parsed.target,
              parsed.checkOnly,
              BrowserConstants.render(ErrorCode.values.toList),
              GeneratorCli.readUtf8(confined)
            )
            outcome.write match {
              case None => outcome
              case Some(content) =>
                GeneratorCli.writeUtf8(confined, root, content) match {
                  case Right(()) => outcome
                  case Left(problem) => Outcome(problem, None, 1)
                }
            }
        }
    }

  def main(args: Array[String]): Unit = {
    val outcome = run(args, Paths.get("").toAbsolutePath)
    println(outcome.message)
    exitStatus(outcome).foreach(status => sys.exit(status))
  }
}
