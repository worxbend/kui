package kui.cluster.domain

import cats.Applicative

import kui.kernel.cluster.BootstrapServers
import kui.kernel.error.KuiError

/** Policy port deciding whether caller-supplied Kafka bootstrap servers may be registered at runtime.
  *
  * Keeps SSRF and URL-policy enforcement out of the pure domain and application layers while letting runtime
  * cluster registration enforce the exact same target-address policy as connectivity probing. Static YAML
  * `kui.clusters[]` startup does not go through this port.
  */
trait BootstrapPolicy[F[_]] {

  /** Checks every broker address in `bootstrap`, returning `Left(ApplicationError.Invalid(...))` when any
    * target is refused or cannot be verified against the active policy.
    */
  def check(bootstrap: BootstrapServers): F[Either[KuiError, Unit]]
}

object BootstrapPolicy {

  /** Policy that admits every syntactically valid `BootstrapServers`, used as the compatible default for
    * tests and callers that do not supply a stricter policy.
    */
  def allowAll[F[_]: Applicative]: BootstrapPolicy[F] =
    new BootstrapPolicy[F] {
      def check(bootstrap: BootstrapServers): F[Either[KuiError, Unit]] =
        Applicative[F].pure(Right(()))
    }
}
