package kui.message.infrastructure

import cats.effect.kernel.{Async, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*

import kui.kernel.ClusterId
import kui.kernel.error.KuiError

/** Per-cluster fail-fast concurrency bulkhead shared by browse consumer and producer factories.
  *
  * Each known cluster receives its own semaphore of `maxConcurrentPerCluster` permits so one busy cluster
  * cannot starve sibling clusters or exhaust heap/sockets. Unknown clusters bypass the map so arbitrary
  * unconfigured cluster ids cannot grow the semaphore table without bound.
  */
final private[infrastructure] class ClusterBulkhead[F[_]: Async] private (
    limit: Long,
    permits: Ref[F, Map[ClusterId, Semaphore[F]]],
    lock: Semaphore[F],
    isKnownCluster: ClusterId => Boolean,
    onFull: ClusterId => KuiError
) {

  def acquire[A](
      cluster: ClusterId
  )(open: => Resource[F, Either[KuiError, A]]): Resource[F, Either[KuiError, A]] =
    if !isKnownCluster(cluster) then open
    else
      Resource.eval(semaphoreFor(cluster)).flatMap { sem =>
        Resource
          .make(sem.tryAcquire)(acquired => Async[F].whenA(acquired)(sem.release))
          .flatMap {
            case false => Resource.pure[F, Either[KuiError, A]](onFull(cluster).asLeft)
            case true => open
          }
      }

  private def semaphoreFor(cluster: ClusterId): F[Semaphore[F]] =
    permits.get.map(_.get(cluster)).flatMap {
      case Some(sem) => sem.pure[F]
      case None =>
        lock.permit.use { _ =>
          permits.get.map(_.get(cluster)).flatMap {
            case Some(sem) => sem.pure[F]
            case None =>
              Semaphore[F](limit).flatTap(sem => permits.update(_.updated(cluster, sem)))
          }
        }
    }
}

private[infrastructure] object ClusterBulkhead {

  def make[F[_]: Async](
      maxConcurrentPerCluster: Int,
      isKnownCluster: ClusterId => Boolean,
      onFull: ClusterId => KuiError
  ): F[ClusterBulkhead[F]] = {
    val limit = math.max(1, maxConcurrentPerCluster).toLong
    (Ref.of[F, Map[ClusterId, Semaphore[F]]](Map.empty), Semaphore[F](1L)).mapN { (permits, lock) =>
      new ClusterBulkhead[F](limit, permits, lock, isKnownCluster, onFull)
    }
  }
}
