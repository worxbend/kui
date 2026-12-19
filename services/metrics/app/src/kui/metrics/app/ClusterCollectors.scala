package kui.metrics.app

import cats.effect.kernel.{Async, Deferred, Ref, Resource}
import cats.effect.std.Semaphore
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.config.ClusterConfig
import kui.kernel.ClusterId

/** Owns one resource per resolved profile. Replacement closes the old collector before opening the new one;
  * unchanged profiles retain their buffers. Each collector is owned by a dedicated `Resource#use` fiber so
  * cancelling acquisition at any boundary — including right as acquisition completes — deterministically
  * releases the resource. The watcher must be released before this owner's drain.
  */
final private[app] class ClusterCollectors[F[_]: Async, A] private (
    entries: Ref[F, Map[ClusterId, (ClusterConfig, A, F[Unit])]],
    gate: Semaphore[F],
    build: ClusterConfig => Resource[F, A]
) {
  def current: F[Map[ClusterId, (ClusterConfig, A)]] =
    entries.get.map(_.view.mapValues { case (profile, value, _) => (profile, value) }.toMap)

  def reconcile(profiles: List[ClusterConfig]): F[Unit] = gate.permit.use { _ =>
    val wanted = profiles.map(profile => profile.id -> profile).toMap
    for {
      held <- entries.get
      stale = held.toList.filterNot { case (id, entry) => wanted.get(id).contains(entry._1) }
      staleOutcomes <- stale.traverse { case (id, entry) =>
        Async[F].uncancelable(_ => entries.update(_ - id) *> entry._3.attempt)
      }
      remaining <- entries.get
      missing = wanted.values.toList.filterNot(profile => remaining.contains(profile.id))
      _ <- missing.traverse_(registerOwned)
      _ <- staleOutcomes.collectFirst { case Left(error) => error }.traverse_(Async[F].raiseError[Unit])
    } yield ()
  }

  private def registerOwned(profile: ClusterConfig): F[Unit] =
    Async[F].uncancelable { poll =>
      for {
        ready <- Deferred[F, Option[Either[Throwable, A]]]
        stop <- Deferred[F, Unit]
        fiber <- build(profile)
          .use(value => ready.complete(Some(Right(value))) *> stop.get)
          .onError(error => ready.complete(Some(Left(error))).void)
          .onCancel(ready.complete(None).void)
          .start
        outcome <- poll(ready.get).onCancel(fiber.cancel)
        _ <- outcome match {
          case Some(Right(value)) =>
            val release: F[Unit] =
              Async[F].uncancelable(_ => stop.complete(()) *> fiber.join.flatMap(_.embed(Async[F].unit)))
            entries
              .modify { current =>
                val previous = current.get(profile.id).map(_._3)
                (current.updated(profile.id, (profile, value, release)), previous)
              }
              .flatMap(_.traverse_(_.attempt.void))
          case Some(Left(error)) =>
            fiber.join *> Async[F].raiseError[Unit](error)
          case None =>
            fiber.join *> poll(Async[F].canceled)
        }
      } yield ()
    }

  def watch(changes: Stream[F, List[ClusterConfig]], logger: StructuredLogger[F]): Resource[F, Unit] =
    changes
      .evalMap(profiles =>
        reconcile(profiles).handleErrorWith(error =>
          logger.error(error)("could not reconcile cluster collectors")
        )
      )
      .compile
      .drain
      .background
      .void

  private def close: F[Unit] = gate.permit.use { _ =>
    entries
      .getAndSet(Map.empty)
      .flatMap(_.values.toList.foldLeft(Async[F].unit) { (release, entry) =>
        release.guarantee(entry._3)
      })
  }
}

private[app] object ClusterCollectors {
  def resource[F[_]: Async, A](initial: List[ClusterConfig])(
      build: ClusterConfig => Resource[F, A]
  ): Resource[F, ClusterCollectors[F, A]] =
    for {
      entries <- Resource.eval(Ref.of[F, Map[ClusterId, (ClusterConfig, A, F[Unit])]](Map.empty))
      gate <- Resource.eval(Semaphore[F](1))
      owner <- Resource.make(Async[F].pure(new ClusterCollectors(entries, gate, build)))(_.close)
      _ <- Resource.eval(owner.reconcile(initial))
    } yield owner
}
