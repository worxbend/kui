package kui.identity.infrastructure

import java.util.Locale

/** Serializes tests that temporarily override the JVM-global default locale.
  *
  * Mill runs test suites concurrently inside one forked JVM; without a shared monitor, overlapping
  * `Locale.setDefault` / `finally` blocks can capture another test's locale as `previous` and leave the JVM
  * default locale mutated for subsequent suites.
  */
private[infrastructure] object LocaleGuard {

  def withDefault[A](locale: Locale)(body: => A): A =
    synchronized {
      val previous = Locale.getDefault
      try {
        Locale.setDefault(locale)
        body
      } finally Locale.setDefault(previous)
    }
}
