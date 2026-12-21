package kui.cluster.client

import scala.util.control.NonFatal

import cats.Functor
import cats.effect.kernel.{Async, Deferred, Ref, Resource}
import cats.effect.std.{Queue, Semaphore}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.ClusterId

/** Owns one resource per resolved cluster profile, keyed by [[ClusterId]].
  *
  * Replacement closes the old collector before opening the new one when [[rebuildKey]] changes; profiles
  * whose [[rebuildKey]] is unchanged atomically update their stored metadata `P` in place without releasing
  * or rebuilding resource `A`. Each collector is owned by a dedicated `Resource#use` fiber so cancelling
  * acquisition at any boundary — including right as acquisition completes — deterministically releases the
  * resource. Any watcher registered via [[watch]] must be released before this owner's drain.
  */
final class ClusterCollectors[F[_]: Async, P, K, A] private (
    entries: Ref[F, Map[ClusterId, ClusterCollectors.Entry[F, P, K, A]]],
    gate: Semaphore[F],
    idOf: P => ClusterId,
    rebuildKey: P => K,
    build: P => Resource[F, A]
) {
  def current: F[Map[ClusterId, (P, A)]] =
    entries.get.map(_.view.mapValues(entry => (entry.profile, entry.value)).toMap)

  def reconcile(profiles: List[P]): F[Unit] = gate.permit.use { _ =>
    val wanted = profiles.map(profile => idOf(profile) -> profile).toMap
    for {
      held <- entries.get
      stale = held.toList.filterNot { case (id, entry) =>
        wanted.get(id).exists(next => rebuildKey(next) == entry.key)
      }
      staleOutcomes <- stale.traverse { case (id, entry) =>
        Async[F].uncancelable(_ => entries.update(_ - id) *> entry.release.attempt)
      }
      _ <- Async[F].uncancelable { _ =>
        entries.update { current =>
          current.map { case (id, entry) =>
            wanted.get(id) match {
              case Some(nextProfile)
                  if rebuildKey(nextProfile) == entry.key && nextProfile != entry.profile =>
                id -> entry.copy(profile = nextProfile)
              case _ =>
                id -> entry
            }
          }
        }
      }
      remaining <- entries.get
      missing = wanted.values.toList
        .filterNot(profile => remaining.contains(idOf(profile)))
        .sortBy(idOf(_).value)
      missingOutcomes <- missing.traverse(registerOwned(_).attempt)
      _ <- raiseAll((staleOutcomes ++ missingOutcomes).collect { case Left(error) => error })
    } yield ()
  }

  private def raiseAll(errors: List[Throwable]): F[Unit] =
    errors match {
      case Nil => Async[F].unit
      case primary :: rest =>
        rest.foreach { secondary =>
          if !(secondary eq primary) then primary.addSuppressed(secondary)
        }
        Async[F].raiseError[Unit](primary)
    }

  private def registerOwned(profile: P): F[Unit] = {
    val id = idOf(profile)
    val key = rebuildKey(profile)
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
                val previous = current.get(id).map(_.release)
                (current.updated(id, ClusterCollectors.Entry(profile, key, value, release)), previous)
              }
              .flatMap(_.traverse_(identity))
          case Some(Left(error)) =>
            fiber.join *> Async[F].raiseError[Unit](error)
          case None =>
            fiber.join *> poll(Async[F].canceled)
        }
      } yield ()
    }
  }

  def watch(changes: Stream[F, List[P]], logger: StructuredLogger[F]): Resource[F, Unit] =
    changes
      .evalMap(profiles =>
        reconcile(profiles).handleErrorWith {
          case NonFatal(error) =>
            Async[F]
              .defer(logger.error(error)("could not reconcile cluster collectors"))
              .recover { case NonFatal(_) => () }
          case fatal =>
            Async[F].raiseError(fatal)
        }
      )
      .compile
      .drain
      .background
      .void

  private def close: F[Unit] = gate.permit.use { _ =>
    entries
      .getAndSet(Map.empty)
      .flatMap(_.values.toList.foldLeft(Async[F].unit) { (release, entry) =>
        release.guarantee(entry.release)
      })
  }
}

object ClusterCollectors {

  final private case class Entry[F[_], P, K, A](
      profile: P,
      key: K,
      value: A,
      release: F[Unit]
  )

  /** Allocates a [[ClusterCollectors]] owner keyed by `idOf` that rebuilds an entry only when `rebuildKey`
    * changes. Metadata-only updates sharing the same `rebuildKey` update the stored `P` in place without
    * releasing or rebuilding `A`.
    */
  def resource[F[_]: Async, P, K, A](
      initial: List[P],
      idOf: P => ClusterId,
      rebuildKey: P => K
  )(
      build: P => Resource[F, A]
  ): Resource[F, ClusterCollectors[F, P, K, A]] =
    for {
      entries <- Resource.eval(Ref.of[F, Map[ClusterId, Entry[F, P, K, A]]](Map.empty))
      gate <- Resource.eval(Semaphore[F](1))
      owner <- Resource.make(Async[F].pure(new ClusterCollectors(entries, gate, idOf, rebuildKey, build)))(
        _.close
      )
      _ <- Resource.eval(owner.reconcile(initial))
    } yield owner

  /** Compatibility overload using full profile equality (`identity`) as the rebuild key. */
  def resource[F[_]: Async, P, A](
      initial: List[P],
      idOf: P => ClusterId
  )(
      build: P => Resource[F, A]
  ): Resource[F, ClusterCollectors[F, P, P, A]] =
    resource[F, P, P, A](initial, idOf, identity)(build)
}

/** Snapshot and change-stream adapter over [[ClusterProfiles]].
  *
  * Registers its invalidation callback before reading the initial snapshot and coalesces rapid notifications
  * through a bounded 1-element wake queue so consumers always reconcile against the latest state rather than
  * stale intermediate snapshots.
  */
object ClusterProfileSnapshots {

  def snapshot[F[_]: Functor](profiles: ClusterProfiles[F]): F[List[ClusterProfile]] =
    snapshot(profiles)(identity)

  def snapshot[F[_]: Functor, P](
      profiles: ClusterProfiles[F]
  )(convert: ClusterProfile => P): F[List[P]] =
    profiles.all.map(_.values.toList.sortBy(_.id.value).map(convert))

  def changes[F[_]: Async](profiles: ClusterProfiles[F]): Stream[F, List[ClusterProfile]] =
    changes(profiles)(identity)

  def changes[F[_]: Async, P](
      profiles: ClusterProfiles[F]
  )(convert: ClusterProfile => P): Stream[F, List[P]] =
    Stream.eval(Queue.bounded[F, Unit](1)).flatMap { wake =>
      Stream
        .resource(Resource.make(profiles.onChange(_ => wake.tryOffer(()).void))(identity))
        .flatMap { _ =>
          Stream.eval(snapshot(profiles)(convert)) ++
            Stream.fromQueueUnterminated(wake).evalMap(_ => snapshot(profiles)(convert))
        }
    }
}
