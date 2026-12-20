package kui.http

import java.nio.file.{Files, Path}

/** The command-line half of every service's `OpenApiDocument`: write the rendered document to a file, or with
  * `--check` fail when the committed file no longer matches it.
  *
  * Each service supplies its own rendering and the Mill module that regenerates it, which is the only part
  * that differs; the exit codes and messages below are what `./mill __.openApiCheck` and its readers depend
  * on, so they are written once rather than ten times.
  *
  * Writing prints the path so a developer can see what changed; checking prints nothing on success, because a
  * check that is quiet when it passes is a check people leave switched on.
  */
object OpenApiDocumentFile {

  private[http] val UsageMessage: String =
    "usage: OpenApiDocument <path to openapi.json> [--check]"

  /** `OpenApiDocument <path> [--check]`, for a service that commits one document. `module` is the Mill module
    * whose `openApi` command regenerates it, named in the failure so the fix is one copy-paste away.
    */
  def main(args: Array[String], module: String, render: => String): Unit =
    finish(run(args, module, render))

  /** Writes `expected` to `target`, or checks that `target` already holds exactly `expected`, exiting 1 when
    * it is missing or stale.
    */
  def emit(target: String, expected: String, check: Boolean, module: String): Unit =
    finish(execute(Path.of(target), expected, check, module))

  private[http] def run(
      args: Array[String],
      module: String,
      render: => String
  ): Either[(Int, String), Option[String]] =
    args.headOption match {
      case None => Left((2, UsageMessage))
      case Some(path) => execute(Path.of(path), render, args.contains("--check"), module)
    }

  private[http] def execute(
      target: Path,
      expected: String,
      check: Boolean,
      module: String
  ): Either[(Int, String), Option[String]] = {
    val label = target.toString
    if !check then {
      Option(target.getParent).foreach { parent =>
        val _ = Files.createDirectories(parent)
      }
      val _ = Files.writeString(target, expected)
      Right(Some(s"wrote $label"))
    } else if !Files.exists(target) then {
      Left((1, s"$label does not exist; run ./mill $module.openApi"))
    } else if Files.readString(target) != expected then {
      Left(
        (
          1,
          s"$label is out of date with the endpoints it is generated from; " +
            s"run ./mill $module.openApi and commit the result"
        )
      )
    } else {
      Right(None)
    }
  }

  private def finish(outcome: Either[(Int, String), Option[String]]): Unit =
    outcome match {
      case Right(Some(message)) => println(message)
      case Right(None) => ()
      case Left((code, message)) =>
        Console.err.println(message)
        sys.exit(code)
    }
}
