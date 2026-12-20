package kui.consumer.application

import cats.data.EitherT
import cats.effect.kernel.Temporal
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.consumer.domain.*
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, GroupId, Offset, TopicName, TopicPartition}
import kui.security.Principal
import kui.security.audit.MutationKind

/** What a delete-offsets actually removed. */
final case class DeletedOffsets(topic: TopicName, partitions: Set[TopicPartition])

trait DeleteGroupUseCase[F[_]] {

  /** Removes the group entirely.
    *
    * `KUI-GROUP-NOT-FOUND` for a group that is not there — confirmed by listing, never by describing.
    * `KUI-GROUP-NOT-EMPTY` for one that still has members. `KUI-READ-ONLY` on a read-only cluster, refused
    * before any Kafka client is touched.
    */
  /** @param principal
    *   who is deleting the group, so the audit record names them. Verified by the route.
    */
  def delete(principal: Principal, cluster: ClusterId, group: GroupId): F[Either[KuiError, Unit]]
}

trait DeleteOffsetsUseCase[F[_]] {

  /** Removes the group's committed offsets for one topic, so it starts again from its `auto.offset.reset`.
    *
    * The partition set comes from the group's **own commits**, not from the topic's partition list: deleting
    * an offset the group never committed is a no-op Kafka answers with an error, and asking the topic service
    * for a partition count would put a second service on this path and make this operation fail whenever that
    * one is down.
    */
  /** @param principal
    *   who is deleting the offsets, so the audit record names them. Verified by the route.
    */
  def delete(
      principal: Principal,
      cluster: ClusterId,
      group: GroupId,
      topic: TopicName
  ): F[Either[KuiError, DeletedOffsets]]
}

object DeleteGroupUseCase {

  val Operation: String = "kui.consumer.deleteGroup"

  def make[F[_]: Temporal](
      admin: ClusterId => GroupAdminPort[F],
      guard: MutationGuard[F],
      logger: StructuredLogger[F]
  ): DeleteGroupUseCase[F] =
    new DeleteGroupUseCase[F] {

      def delete(principal: Principal, cluster: ClusterId, group: GroupId): F[Either[KuiError, Unit]] =
        guard.guardAudited(principal, cluster, MutationKind.DeleteGroup, group.value) {
          val port = admin(cluster)

          (for {
            found <- EitherT(GroupPreconditions.existsAndEmpty(port, group, requireCommittedOffsets = true))
            before = GroupPreconditions.committedOf(found)
            safeGroup = LogSanitizer.sanitize(group.value)
            _ <- EitherT.liftF(
              MutationGuard.safeLog(
                logger.info(
                  Map("cluster.id" -> cluster.value, "group.id" -> safeGroup, "operation" -> Operation)
                )(s"deleting consumer group $safeGroup")
              )
            )
            _ <- EitherT(port.deleteGroup(group))
          } yield AuditedOutcome((), before = AuditOffsets.of(before), after = Map.empty)).value
        }
    }
}

object DeleteOffsetsUseCase {

  val Operation: String = "kui.consumer.deleteOffsets"

  def make[F[_]: Temporal](
      admin: ClusterId => GroupAdminPort[F],
      guard: MutationGuard[F],
      logger: StructuredLogger[F]
  ): DeleteOffsetsUseCase[F] =
    new DeleteOffsetsUseCase[F] {

      def delete(
          principal: Principal,
          cluster: ClusterId,
          group: GroupId,
          topic: TopicName
      ): F[Either[KuiError, DeletedOffsets]] =
        guard.guardAudited(
          principal,
          cluster,
          MutationKind.DeleteOffsets,
          s"${group.value}/${topic.value}"
        ) {
          val port = admin(cluster)

          (for {
            found <- EitherT(GroupPreconditions.existsAndEmpty(port, group, requireCommittedOffsets = true))
            committed = GroupPreconditions.committedOf(found)
            partitions = committed.keySet.filter(_.topic == topic)
            outcome <-
              if partitions.isEmpty then
                // Nothing to delete is not a failure and not a lie: the group holds no committed
                // offsets for this topic, which is the state the caller asked for.
                EitherT.pure[F, KuiError](AuditedOutcome(DeletedOffsets(topic, Set.empty)))
              else {
                val safeGroup = LogSanitizer.sanitize(group.value)
                for {
                  _ <- EitherT.liftF(
                    MutationGuard.safeLog(
                      logger.info(
                        Map("cluster.id" -> cluster.value, "group.id" -> safeGroup, "operation" -> Operation)
                      )(s"deleting ${partitions.size} committed offset(s) of $safeGroup for ${topic.value}")
                    )
                  )
                  _ <- EitherT(port.deleteOffsets(group, partitions))
                } yield AuditedOutcome(
                  DeletedOffsets(topic, partitions),
                  before = AuditOffsets.of(committed.view.filterKeys(partitions.contains).toMap),
                  after = Map.empty
                )
              }
          } yield outcome).value
        }
    }
}

/** The two checks every consumer-group mutation makes, in one place so they cannot drift apart. */
private[application] object GroupPreconditions {

  /** The group is really there, and it is empty in both senses (DEVPLAN §10 D4).
    *
    * Existence by listing, never by describing: a describe of an absent group answers with a fabricated dead
    * group, so it cannot tell these two apart.
    */
  def existsAndEmpty[F[_]: Temporal](
      port: GroupAdminPort[F],
      group: GroupId,
      requireCommittedOffsets: Boolean = true
  ): F[Either[KuiError, ConsumerGroup]] =
    port.exists(group).flatMap {
      case Left(error) => error.asLeft[ConsumerGroup].pure[F]
      case Right(false) =>
        ApplicationError
          .NotFound("consumer group", group.value, ErrorCode.GroupNotFound)
          .asLeft[ConsumerGroup]
          .pure[F]
      case Right(true) =>
        port.describe(List(group)).map {
          case Left(error) => error.asLeft[ConsumerGroup]
          case Right(described) =>
            described.get(group) match {
              case None =>
                ApplicationError
                  .InvalidState(s"consumer group ${group.value} could not be described")
                  .asLeft[ConsumerGroup]
              case Some(found)
                  if !found.completeness.membersKnown ||
                    (requireCommittedOffsets && !found.completeness.committedOffsetsKnown) =>
                val missing =
                  if requireCommittedOffsets then "members or committed offsets are unknown"
                  else "members are unknown"
                ApplicationError
                  .InvalidState(s"consumer group ${group.value} $missing")
                  .asLeft[ConsumerGroup]
              case Some(found) =>
                found.offsetChangeRefusal match {
                  case None => found.asRight[KuiError]
                  case Some(reason) if found.members.nonEmpty =>
                    ApplicationError.Refused(ErrorCode.GroupNotEmpty, reason).asLeft[ConsumerGroup]
                  case Some(reason) => ApplicationError.InvalidState(reason).asLeft[ConsumerGroup]
                }
            }
        }
    }

  /** Where the group's offsets are, for the audit record, read from a `ConsumerGroup` already fetched by
    * `existsAndEmpty` rather than describing the group again.
    */
  def committedOf(found: ConsumerGroup): Map[TopicPartition, Offset] =
    found.subscriptions.flatMap { subscription =>
      subscription.partitions.flatMap { state =>
        state.committed.map(offset => TopicPartition(subscription.topic, state.partition) -> offset)
      }
    }.toMap
}
