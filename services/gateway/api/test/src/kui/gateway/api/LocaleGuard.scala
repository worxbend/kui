package kui.gateway.api

import java.util.Locale

/** Serializes JVM-global `Locale.setDefault` mutations across concurrent test suites in
  * `services.gateway.api.test` so locale-portability checks never race with unrelated suites or async
  * Netty/HTTP I/O.
  */
private[api] object LocaleGuard {
  private val lock = new AnyRef

  def withDefaultLocale[A](locale: Locale)(thunk: => A): A =
    lock.synchronized {
      val previous = Locale.getDefault
      Locale.setDefault(locale)
      try thunk
      finally Locale.setDefault(previous)
    }
}
