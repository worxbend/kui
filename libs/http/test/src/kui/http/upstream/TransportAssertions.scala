package kui.http.upstream

import scala.reflect.ClassTag

import munit.Assertions

/** Cause-chain assertion helpers for HTTP transport suites so failure assertions pin the exact typed error
  * rather than accepting any `Left`.
  */
private[upstream] object TransportAssertions {

  def assertLeftCause[E <: Throwable: ClassTag](
      result: Either[Throwable, ?],
      clue: String = ""
  )(using assertions: Assertions, loc: munit.Location): Unit = {
    val expected = summon[ClassTag[E]].runtimeClass
    result match {
      case Right(value) =>
        val prefix = if clue.isEmpty then "" else s"$clue: "
        assertions.fail(s"${prefix}expected failure with cause ${expected.getName}, got Right($value)")
      case Left(error) =>
        val matched = Failover.hasCause(error)(expected.isInstance)
        val prefix = if clue.isEmpty then "" else s"$clue: "
        assertions.assert(
          matched,
          s"${prefix}expected cause ${expected.getName}, got:\n${renderCauseChain(error)}"
        )
    }
  }

  def renderCauseChain(error: Throwable): String = {
    val causes = Iterator
      .iterate(Option(error))(_.flatMap(value => Option(value.getCause)))
      .takeWhile(_.nonEmpty)
      .take(Failover.DefaultMaxCauseDepth + 1)
    causes.flatten.map(value => s"${value.getClass.getName}: ${value.getMessage}").mkString("\n")
  }
}
