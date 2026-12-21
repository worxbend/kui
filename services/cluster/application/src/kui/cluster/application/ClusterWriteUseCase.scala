package kui.cluster.application

import scala.annotation.unused
import scala.util.control.NonFatal

import cats.effect.kernel.Concurrent
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.domain.{BootstrapPolicy, ClusterConfigStore, ClusterProfile, ProfileOrigin, ProfileVersion}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, KuiError}

/** Registering or replacing one cluster at runtime.
  *
  * Three lines of orchestration, and each one is there for a reason a caller cannot supply:
  *
  *   1. the write goes through the store's optimistic version check, so two replicas writing the same key
  *      produce one winner and one conflict rather than a lost update;
  *   2. the store's own contract is that `put` returns only once the record is readable back, so a success
  *      here means the change is already visible to every replica that has caught up;
  *   3. the registry is reloaded before the answer is given, so the very next read from *this* replica sees
  *      the cluster that was just written. Without it, a caller could write a cluster and immediately fail to
  *      read it back from the same process, which reads as data loss and is not.
  *
  * The cluster service is the single writer of `cluster/<id>` (ADR-036). Nothing else in KUI may write that
  * key, which is what makes the version check sufficient as a serialisation point.
  */
trait ClusterWriteUseCase[F[_]] {

  /** Writes the profile, expecting the store to currently hold `expected`.
    *
    * `ProfileVersion.Static` — zero — means "create; fail if it exists", which is the same check with the
    * same code path rather than a second endpoint.
    */
  def put(profile: ClusterProfile, expected: ProfileVersion): F[Either[KuiError, ClusterProfile]]

  /** Actor-attributed variant of [[put]] that forwards a pseudonymous actor identifier and principal kind for
    * audit logging and store attribution. Defaults to delegating to the 2-arg [[put]] for compatibility.
    */
  def put(
      profile: ClusterProfile,
      expected: ProfileVersion,
      @unused actorId: String,
      @unused principalKind: String
  ): F[Either[KuiError, ClusterProfile]] =
    put(profile, expected)

  /** Removes the cluster, expecting the store to currently hold `expected`.
    *
    * The same three steps as [[put]], and one more that only removal needs. A cluster this deployment also
    * declares in its *static* configuration cannot be removed at all: the store record would go, the next
    * resolve would put the configured profile straight back, and the operator would watch a row they deleted
    * reappear. That is refused here, by name, with the file that has to change instead.
    */
  def delete(id: ClusterId, expected: ProfileVersion): F[Either[KuiError, Unit]]

  /** Actor-attributed variant of [[delete]] that forwards a pseudonymous actor identifier and principal kind
    * for audit logging and store attribution. Defaults to delegating to the 2-arg [[delete]] for
    * compatibility.
    */
  def delete(
      id: ClusterId,
      expected: ProfileVersion,
      @unused actorId: String,
      @unused principalKind: String
  ): F[Either[KuiError, Unit]] =
    delete(id, expected)
}

object ClusterWriteUseCase {

  val Operation: String = "kui.cluster.write"

  /** The refusal a caller sees for a cluster this deployment declares in a file.
    *
    * `Conflict` rather than `Forbidden`: nothing is wrong with the caller's permissions, the request is
    * simply incompatible with the state of the deployment, and the message names the state.
    */
  def staticallyDefined(id: ClusterId): KuiError =
    ApplicationError.Conflict(
      s"cluster '${id.value}' is declared in this deployment's configuration file; remove it from " +
        "kui.clusters[] and restart, or it will be resolved again on the next reload"
    )

  def make[F[_]: Concurrent](
      registry: ClusterRegistry[F],
      store: ClusterConfigStore[F],
      logger: StructuredLogger[F]
  ): ClusterWriteUseCase[F] =
    make[F](registry, store, logger, BootstrapPolicy.allowAll[F])

  def make[F[_]: Concurrent](
      registry: ClusterRegistry[F],
      store: ClusterConfigStore[F],
      logger: StructuredLogger[F],
      bootstrapPolicy: BootstrapPolicy[F]
  ): ClusterWriteUseCase[F] =
    new ClusterWriteUseCase[F] {

      private val context: Map[String, String] =
        Map("service.name" -> ClusterService.Id.value, "operation" -> Operation)

      private def safeLog(effect: => F[Unit]): F[Unit] =
        Concurrent[F].unit.flatMap { _ =>
          try effect.recover { case NonFatal(_) => () }
          catch { case NonFatal(_) => Concurrent[F].unit }
        }

      private def actorFields(actor: Option[(String, String)], outcome: String): Map[String, String] =
        actor match {
          case None => Map.empty
          case Some((actorId, principalKind)) =>
            Map(
              "user.id" -> actorId,
              "principal.kind" -> principalKind,
              "outcome" -> outcome
            )
        }

      def delete(id: ClusterId, expected: ProfileVersion): F[Either[KuiError, Unit]] =
        doDelete(id, expected, actor = None)

      override def delete(
          id: ClusterId,
          expected: ProfileVersion,
          actorId: String,
          principalKind: String
      ): F[Either[KuiError, Unit]] =
        doDelete(id, expected, actor = Some((actorId, principalKind)))

      private def doDelete(
          id: ClusterId,
          expected: ProfileVersion,
          actor: Option[(String, String)]
      ): F[Either[KuiError, Unit]] =
        registry.resolve(id).flatMap {
          case Left(error) =>
            actor
              .traverse_ { (actorId, principalKind) =>
                safeLog(
                  logger.warn(
                    context ++ Map(
                      "cluster.id" -> id.value,
                      "version.from" -> expected.value.toString,
                      "user.id" -> actorId,
                      "principal.kind" -> principalKind,
                      "outcome" -> "failed"
                    )
                  )(s"the cluster could not be removed: ${error.code.wire}")
                )
              }
              .as(error.asLeft[Unit])

          // Static, or static-then-stored: the file this process was started with still names it. Removing
          // the store record would leave the row on the screen, which reads as a delete that silently
          // failed.
          case Right(profile) if profile.origin != ProfileOrigin.Stored =>
            val refused = ClusterWriteUseCase.staticallyDefined(id)
            actor
              .traverse_ { (actorId, principalKind) =>
                safeLog(
                  logger.warn(
                    context ++ Map(
                      "cluster.id" -> id.value,
                      "version.from" -> expected.value.toString,
                      "user.id" -> actorId,
                      "principal.kind" -> principalKind,
                      "outcome" -> "rejected"
                    )
                  )(s"the cluster could not be removed: ${refused.code.wire}")
                )
              }
              .as((refused: KuiError).asLeft[Unit])

          case Right(_) =>
            val deletion = actor match {
              case Some((actorId, _)) => store.delete(id, expected, actorId)
              case None => store.delete(id, expected)
            }
            deletion.flatMap {
              case Left(error) =>
                val base = context ++ Map("cluster.id" -> id.value) ++
                  actor
                    .fold(Map.empty[String, String])(_ => Map("version.from" -> expected.value.toString)) ++
                  actorFields(actor, "failed")
                safeLog(
                  logger.warn(base)(
                    s"the cluster could not be removed: ${error.message}"
                  )
                ).as(error.asLeft[Unit])

              case Right(()) =>
                // Reload before answering, for the mirror image of `put`'s reason: a caller that removed a
                // cluster and could immediately still read it back would reasonably retry the delete.
                registry.reload *>
                  safeLog(
                    logger.info(
                      context ++ Map(
                        "cluster.id" -> id.value,
                        "version.from" -> expected.value.toString
                      ) ++ actorFields(actor, "succeeded")
                    )("a cluster was removed")
                  ).as(().asRight[KuiError])
            }
        }

      def put(profile: ClusterProfile, expected: ProfileVersion): F[Either[KuiError, ClusterProfile]] =
        doPut(profile, expected, actor = None)

      override def put(
          profile: ClusterProfile,
          expected: ProfileVersion,
          actorId: String,
          principalKind: String
      ): F[Either[KuiError, ClusterProfile]] =
        doPut(profile, expected, actor = Some((actorId, principalKind)))

      private def doPut(
          profile: ClusterProfile,
          expected: ProfileVersion,
          actor: Option[(String, String)]
      ): F[Either[KuiError, ClusterProfile]] =
        bootstrapPolicy.check(profile.bootstrap).flatMap {
          case Left(error) =>
            val base = context ++ Map("cluster.id" -> profile.id.value) ++
              actor.fold(Map.empty[String, String])(_ => Map("version.from" -> expected.value.toString)) ++
              actorFields(actor, "rejected")
            safeLog(
              logger.warn(base)(
                s"the cluster could not be written: ${error.code.wire}"
              )
            ).as(error.asLeft[ClusterProfile])

          case Right(()) =>
            val write = actor match {
              case Some((actorId, _)) => store.put(profile, expected, actorId)
              case None => store.put(profile, expected)
            }
            write.flatMap {
              case Left(error) =>
                val base = context ++ Map("cluster.id" -> profile.id.value) ++
                  actor
                    .fold(Map.empty[String, String])(_ => Map("version.from" -> expected.value.toString)) ++
                  actorFields(actor, "failed")
                safeLog(
                  logger.warn(base)(
                    s"the cluster could not be written: ${error.message}"
                  )
                ).as(error.asLeft[ClusterProfile])

              case Right(written) =>
                // Reload before answering, never after. A caller that wrote a cluster and could not
                // immediately read it back from the same process would reasonably conclude the write was
                // lost - and the log line below is what says otherwise when someone asks later.
                registry.reload *>
                  safeLog(
                    logger.info(
                      context ++ Map(
                        "cluster.id" -> written.id.value,
                        "version.from" -> expected.value.toString,
                        "version.to" -> written.version.value.toString
                      ) ++ actorFields(actor, "succeeded")
                    )("a cluster was written")
                  ).as(written.asRight[KuiError])
            }
        }
    }
}
