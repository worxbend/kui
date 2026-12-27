package kui.message.application.purge

import java.time.Instant

import scala.util.Try

import cats.data.EitherT
import cats.effect.kernel.Temporal
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, TopicName}
import kui.message.application.produce.MutationGuard
import kui.message.domain.ports.{ClusterProfileSource, RecordDeleter}
import kui.message.domain.{PurgePlan, PurgeResult}
import kui.security.Principal
import kui.security.audit.{MutationAuditPolicy, MutationKind}

/** A plan, and the token that authorises applying exactly it (ADR-045).
  *
  * Named `PurgeOffer` and not `PlannedPurge` because the domain already has a `PlannedPurge`, which is one
  * *partition* of a plan. Two types with one name in two layers is the drift the layering rules exist to
  * prevent, and here the compiler would only have caught it at the import.
  */
final case class PurgeOffer(plan: PurgePlan, token: String, expiresAt: Instant)

/** Emptying a topic (`MS-008`), in two phases.
  *
  * ==Why this operation, of all of them, is the one ADR-045 was written for==
  *
  * `POST …/purge` says nothing about what it destroys. What it destroys is however many records the topic
  * happens to be holding when the broker is asked, which only the broker knows, which changes while the
  * operator is deciding, and which cannot be recovered afterwards by any means: `deleteRecords` moves a log's
  * low watermark and everything below it is gone. So the first call resolves the numbers and changes nothing,
  * the operator confirms those numbers, and the second call deletes **exactly** up to the offsets the first
  * one named — not a recomputation, which by then would include records that arrived after the operator read
  * the figure and agreed to lose it.
  *
  * ==What it deliberately is not==
  *
  * It is not delete-and-recreate. The reference product empties a topic that way, retrying the create while
  * the deletion is still in flight. That throws away the topic's identity, leaves every consumer group's
  * committed offsets pointed at a log that no longer exists, and races automatic topic creation. This empties
  * the log and leaves the topic, its configuration and its partition count untouched, which is what an
  * operator asking to purge a topic means.
  */
trait PurgeUseCase[F[_]] {

  /** What emptying this topic would destroy. Reads; changes nothing. */
  def plan(cluster: ClusterId, topic: TopicName): F[Either[KuiError, PurgeOffer]]

  /** Principal-bound [[plan]] (SEC-11). Defaults to [[plan]] for test doubles. */
  def plan(
      @scala.annotation.unused principal: Principal,
      cluster: ClusterId,
      topic: TopicName
  ): F[Either[KuiError, PurgeOffer]] =
    plan(cluster, topic)

  /** Delete exactly the records the token names, and answer with what the broker reported per partition.
    *
    * @param principal
    *   who is emptying the topic, so the audit record names them. Verified by the route.
    */
  def apply(
      principal: Principal,
      cluster: ClusterId,
      topic: TopicName,
      token: String
  ): F[Either[KuiError, (PurgePlan, PurgeResult)]]
}

object PurgeUseCase {

  def make[F[_]: Temporal](
      deleter: RecordDeleter[F],
      profiles: ClusterProfileSource[F],
      guard: MutationGuard[F],
      tokens: PurgeToken[F],
      logger: StructuredLogger[F]
  ): PurgeUseCase[F] =
    new PurgeUseCase[F] {

      def plan(cluster: ClusterId, topic: TopicName): F[Either[KuiError, PurgeOffer]] =
        plan(Principal.Anonymous, cluster, topic)

      override def plan(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName
      ): F[Either[KuiError, PurgeOffer]] =
        (for {
          // The read-only refusal, made here as well as in the guard, so that a screen never renders a
          // plan the operator is not allowed to apply. It is not a second copy of the policy — both
          // read the same profile flag — and the guard still makes the decision that matters, in the
          // breath before the write.
          _ <- EitherT(writable(cluster))
          identity <- EitherT(deleter.topicId(cluster, topic))
          partitions <- EitherT(deleter.watermarks(cluster, topic))
          currentIdentity <- EitherT(deleter.topicId(cluster, topic))
          _ <- EitherT.fromEither[F](
            Either.cond(
              identity.nonEmpty && identity == currentIdentity,
              (),
              ApplicationError
                .Refused(ErrorCode.InvalidState, "the topic changed while planning; plan again"): KuiError
            )
          )
          policy <- EitherT.liftF(deleter.cleanupPolicy(cluster, topic))
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          plan = PurgePlan.of(topic, partitions, policy, now)
          expiresAt = now.plus(PurgeToken.Ttl)
          token <- EitherT(
            tokens.mintChecked(
              cluster,
              topic,
              plan.partitions.filterNot(_.isEmpty),
              expiresAt,
              identity,
              principal.name.value
            )
          )
          _ <- EitherT.liftF(
            Temporal[F].unit.flatMap { _ =>
              Try(
                logger.info(context(cluster, topic))(
                  s"planned a purge of ${plan.records} record(s) across ${plan.deletions.size} partition(s)"
                )
              ).fold(_ => Temporal[F].unit, _.handleError(_ => ()))
            }
          )
        } yield PurgeOffer(plan, token, expiresAt)).value

      def apply(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName,
          token: String
      ): F[Either[KuiError, (PurgePlan, PurgeResult)]] =
        (for {
          // ADR-047: refuse read-only (and unknown) clusters before any Kafka AdminClient RPC, and record
          // the refusal as every other mutation's is.
          _ <- EitherT(refusedUnlessWritable(principal, cluster, topic))
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          // Verify token length, HMAC signature, expiry, cluster, topic, principal, and single-use before
          // contacting Kafka.
          verified <- EitherT(tokens.verifyClaims(cluster, topic, token, now, principal.name.value))
          planned = verified.partitions
          identity <- EitherT(deleter.topicId(cluster, topic))
          _ <- EitherT.fromEither[F](
            Either.cond(
              identity.nonEmpty && verified.topicId == identity,
              (),
              PurgeToken.InvalidToken
            )
          )
          plan = PurgePlan.of(topic, planned, None, now)
          _ <- EitherT.fromEither[F](
            // A token over no partitions or only zero-width partitions is a plan for a topic that was
            // already empty. Applying it would ask Kafka to delete nothing, which is a call that can still
            // fail and can never help.
            Either.cond(
              !plan.isNoOp,
              (),
              ApplicationError.Refused(
                ErrorCode.InvalidState,
                "that purge was planned against a topic with no records in it, so there is nothing to delete"
              ): KuiError
            )
          )
          nonEmptyPartitions = plan.partitions.filterNot(_.isEmpty)
          result <- EitherT(
            guard.guardPrepared(
              principal = principal,
              cluster = cluster,
              kind = MutationKind.Purge,
              resource = topic.value,
              // The partitions and the offsets, because "who emptied this topic, and how much went"
              // is the question this trail exists to answer. No record content: an audit log is read
              // by more people than the topic it describes (ADR-023).
              detail = Map(
                "partitions" -> plan.deletions.size.toString,
                "records" -> plan.records.toString,
                "deletedBefore" -> nonEmptyPartitions
                  .sortBy(_.partition.value)
                  .map(one => s"${one.partition.value}:${one.deleteBefore.value}")
                  .mkString(",")
              )
            )(
              (for {
                current <- EitherT(deleter.topicId(cluster, topic))
                _ <- EitherT.fromEither[F](
                  Either.cond(
                    identity.nonEmpty && current == identity,
                    (),
                    ApplicationError
                      .Refused(ErrorCode.InvalidState, "the topic changed; plan the purge again"): KuiError
                  )
                )
              } yield ()).value
            )(_ => deleter.deleteBefore(cluster, topic, plan.deletions))
          )
        } yield (plan, result)).value

      private def context(cluster: ClusterId, topic: TopicName): Map[String, String] =
        Map(
          "service.name" -> MutationGuard.ServiceName,
          "cluster.id" -> cluster.value,
          "topic" -> topic.value
        )

      /** `Right(())` when this cluster may be changed at all. */
      private def writable(cluster: ClusterId): F[Either[KuiError, Unit]] =
        profiles.cluster(cluster).map {
          case Left(error) => error.asLeft[Unit]
          case Right(profile) if profile.readOnly =>
            MutationAuditPolicy.readOnlyRefusal(profile.name, MutationKind.Purge.operation).asLeft[Unit]
          case Right(_) => ().asRight[KuiError]
        }

      /** `writable`, with a refusal recorded in the audit trail before it is returned.
        *
        * The early check exists so that a read-only or unknown cluster costs no Kafka RPC and no token
        * verification. Answered on its own it was the one refusal of the most destructive operation in the
        * service that left no record, while a produce or resend refused for the same reason left one. So a
        * refusal is handed to the guard, which is the only writer of audit records: it resolves the profile
        * again and records `Refused` for a read-only cluster or `Failed` for an unknown one, without running
        * anything, exactly once. Its answer is the same error this check reached, worded by the same policy.
        *
        * Should the profile change between the two reads and the guard find the cluster writable, it runs the
        * refusal as the operation and records that instead; either way the attempt has one record and nothing
        * reaches Kafka. A writable cluster is not recorded here: its attempt is recorded once, by the guard
        * around the delete, or not at all if the token is refused first.
        */
      private def refusedUnlessWritable(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName
      ): F[Either[KuiError, Unit]] =
        writable(cluster).flatMap {
          case Left(refusal) =>
            guard.guardPrepared(principal, cluster, MutationKind.Purge, topic.value)(
              refusal.asLeft[Unit].pure[F]
            )(_ => refusal.asLeft[Unit].pure[F])
          case Right(()) => ().asRight[KuiError].pure[F]
        }
    }
}
