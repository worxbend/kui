package kui.config

import java.util.Locale

/** Serializes tests that temporarily mutate the JVM-global default locale.
  *
  * MUnit runs suites concurrently within the same JVM, so unsynchronized `Locale.setDefault` calls race: one
  * suite can capture another suite's temporary `tr-TR` locale as `previous` and leave the JVM default
  * permanently mutated.
  */
private[config] object LocaleGuard {

  def withDefaultLocale[A](locale: Locale)(body: => A): A = synchronized {
    val previous = Locale.getDefault
    try {
      Locale.setDefault(locale)
      body
    } finally Locale.setDefault(previous)
  }
}
