package kui.cluster.app

import java.nio.file.Files

import cats.effect.{IO, Resource}
import munit.CatsEffectSuite

import kui.config.LogFormat

/** How this process refuses to start on a configuration it cannot accept.
  *
  * Every case here is a failure path, and failure paths are the ones that go untested and then turn out, on
  * the day they matter, to print a stack trace or — far worse — to start anyway.
  *
  * The principal-codec cases used to be here too. They moved to
  * `kui.http.principal.ProcessPrincipalCodecSuite` along with the code, when the topic, message and consumer
  * services grew processes of their own and the decision stopped belonging to one service.
  */
final class MainConfigFailureSuite extends CatsEffectSuite {

  /** Tracked classpath fixture containing three independent mistakes so a load that stopped at the first
    * would be visible.
    */
  private val multipleErrorsResource: String = "/config/multiple-errors.yaml"

  /** Materializes the tracked classpath fixture into a temporary file for `--config` so this suite never
    * walks outside its own Mill test sandbox.
    */
  private def multipleErrorsFile: Resource[IO, String] =
    Resource
      .make(
        IO.blocking(Option(getClass.getResourceAsStream(multipleErrorsResource)))
          .flatMap(maybe =>
            IO.fromOption(maybe)(
              new IllegalStateException(s"missing test resource: $multipleErrorsResource")
            )
          )
          .bracket(stream =>
            IO.blocking {
              val bytes = stream.readAllBytes()
              val path = Files.createTempFile("kui-cluster-multiple-errors-", ".yaml")
              Files.write(path, bytes)
            }
          )(stream => IO.blocking(stream.close()))
      )(path => IO.blocking(Files.deleteIfExists(path)).void)
      .map(_.toString)

  test("invalidConfigExitsWithCodeOneAndPrintsEveryProblem") {
    multipleErrorsFile.use { configPath =>
      Main
        .run(List("--config", configPath))
        .map(exit =>
          // Non-zero, so an orchestrator and a CI job both notice. The three problems themselves go
          // to standard error, which is asserted below through the loader that produces them —
          // `Main` prints exactly `ConfigErrors.render` and adds nothing.
          assertEquals(exit.code, 1)
        )
    }
  }

  test("everyProblemIsReportedRatherThanOnlyTheFirst") {
    multipleErrorsFile.use { configPath =>
      kui.config.KuiConfigSource
        .load[IO](List("--config", configPath), files = Nil)
        .map {
          case Right(config) => fail(s"the file should not have loaded: $config")
          case Left(errors) =>
            // Fixing configuration one message per restart is miserable, so all three are reported.
            assertEquals(errors.problems.length, 3, errors.render)
            assert(errors.render.contains("kui.server.port"), errors.render)
            assert(errors.render.contains("kui.telemetry.logFormat"), errors.render)
        }
    }
  }

  test("logbackSelectionOnlyOverridesForText") {
    // `json` is Logback's own default lookup, so the property is left unset: one fewer thing that
    // can be pointed at a file nobody expects.
    assertEquals(kui.observability.LogbackSelection.resourceFor(LogFormat.Json), None)
    assertEquals(kui.observability.LogbackSelection.resourceFor(LogFormat.Text), Some("logback-text.xml"))
  }
}
