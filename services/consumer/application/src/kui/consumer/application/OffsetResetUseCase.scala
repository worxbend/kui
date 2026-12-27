package kui.consumer.application

import java.time.Instant

import scala.concurrent.duration.*

import cats.data.EitherT
import cats.effect.kernel.Temporal
import org.typelevel.log4cats.StructuredLogger

import kui.consumer.domain.*
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, GroupId, TopicPartition}
import kui.security.Principal
import kui.security.audit.MutationKind

/** A plan, and the token that authorises applying exactly it. */
final case class PlannedReset(plan: ResetPlan, token: String, expiresAt: Instant)

/** The two halves of an offset reset: work out what would happen, then do exactly that (ADR-045).
  *
  * The split is not ceremony. A form submission carries what the operator typed — "the beginning", "two hours
  * ago", "offset 900 000" — and none of those is a number until it has been resolved against the cluster,
  * clamped into the range each partition holds, and put through KIP-122's rule for a timestamp with no
  * matching record. The operator confirms the resolved offsets, and the apply step writes those and nothing
  * else.
  */
trait OffsetResetUseCase[F[_]] {

  /** Resolve the spec against live offsets and return what would be written.
    *
    * Order: the group exists (by listing, never by describing) → the cluster is not read-only → the group is
    * empty in both senses → the offset window → the planner → the token. A read-only cluster is refused here
    * as well as at apply, so the wizard never renders a plan the operator cannot apply.
    */
  def plan(
      cluster: ClusterId,
      group: GroupId,
      scope: ResetScope,
      spec: ResetSpec
  ): F[Either[KuiError, PlannedReset]]

  /** Principal-bound [[plan]] (SEC-11). Defaults to [[plan]] for test doubles. */
  def plan(
      @scala.annotation.unused principal: Principal,
      cluster: ClusterId,
      group: GroupId,
      scope: ResetScope,
      spec: ResetSpec
  ): F[Either[KuiError, PlannedReset]] =
    plan(cluster, group, scope, spec)

  /** Apply exactly the plan the token names.
    *
    * Order: verify the token → **re-check the precondition** → the guard (read-only, audit, invalidation) →
    * the write. Nothing stands between the re-check and the write but the write itself: the precondition is
    * checked at plan time and again here because the two-phase flow makes the window between them wider, not
    * narrower, and the broker's own rejection is a third line of defence rather than the first.
    */
  def apply(
      principal: Principal,
      cluster: ClusterId,
      group: GroupId,
      token: String
  ): F[Either[KuiError, ResetPlan]]
}

object OffsetResetUseCase {

  val Operation: String = "kui.consumer.reset"

  /** Five minutes: long enough to read a plan of a hundred partitions, short enough that the cluster it was
    * computed against is still recognisably the same one.
    */
  val TokenTtl: FiniteDuration = 5.minutes

  def make[F[_]: Temporal](
      admin: ClusterId => GroupAdminPort[F],
      guard: MutationGuard[F],
      profiles: ClusterProfileSource[F],
      tokens: PlanToken[F],
      logger: StructuredLogger[F]
  ): OffsetResetUseCase[F] =
    new OffsetResetUseCase[F] {

      private def context(cluster: ClusterId, group: GroupId): Map[String, String] =
        Map(
          "service.name" -> ConsumerService.Id.value,
          "operation" -> Operation,
          "cluster.id" -> cluster.value,
          "group.id" -> LogSanitizer.sanitize(group.value)
        )

      def plan(
          cluster: ClusterId,
          group: GroupId,
          scope: ResetScope,
          spec: ResetSpec
      ): F[Either[KuiError, PlannedReset]] =
        plan(Principal.Anonymous, cluster, group, scope, spec)

      override def plan(
          principal: Principal,
          cluster: ClusterId,
          group: GroupId,
          scope: ResetScope,
          spec: ResetSpec
      ): F[Either[KuiError, PlannedReset]] = {
        val port = admin(cluster)

        (for {
          profile <- EitherT(profiles.profileOf(cluster))
          _ <- EitherT.fromEither[F](
            Either.cond(
              !profile.readOnly,
              (),
              ApplicationError.Refused(
                ErrorCode.ReadOnly,
                s"cluster ${profile.displayName} is configured read-only, so its consumer groups cannot be reset"
              ): KuiError
            )
          )
          found <- EitherT(
            GroupPreconditions.existsAndEmpty(
              port,
              group,
              requireCommittedOffsets = requiresCommittedScope(scope, spec)
            )
          )
          resolvedScope = expandScope(scope, spec, found)
          _ <- EitherT.fromEither[F](
            ResetPlanner.validateScope(resolvedScope, spec).left.map(refusalToError)
          )
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          window <- EitherT(port.offsetWindow(group, resolvedScope, ResetPlanner.timestampOf(spec, now)))
          planned <- EitherT.fromEither[F](
            ResetPlanner.plan(group, resolvedScope, spec, window, now).left.map(refusalToError)
          )
          expiresAt = now.plusMillis(TokenTtl.toMillis)
          token <- EitherT.liftF(tokens.mint(cluster, planned, expiresAt, principal.name.value))
          _ <- EitherT.liftF(
            MutationGuard.safeLog(
              logger.info(context(cluster, group))(
                s"planned a ${planned.spec.target.wire} reset over ${planned.partitions.size} partition(s), " +
                  s"${planned.warnings.size} warning(s)"
              )
            )
          )
        } yield PlannedReset(planned, token, expiresAt)).value
      }

      def apply(
          principal: Principal,
          cluster: ClusterId,
          group: GroupId,
          token: String
      ): F[Either[KuiError, ResetPlan]] =
        (for {
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          plan <- EitherT(tokens.verify(cluster, group, token, now, principal.name.value))
          applied <- EitherT(
            guard.guardAudited(principal, cluster, MutationKind.ResetOffsets, group.value) {
              val port = admin(cluster)
              (for {
                // Re-check the precondition inside the guard so read-only refusal and auditing always
                // execute before any Kafka client call. The group can have gained a member since the plan
                // was rendered, and that is precisely the race the two-phase flow widens.
                _ <- EitherT(GroupPreconditions.existsAndEmpty(port, group, requireCommittedOffsets = false))
                window <- EitherT(port.offsetWindow(group, plan.scope, None))
                _ <- EitherT.fromEither[F](requireRetainedTargets(plan, window))
                before = window.committed.view.filterKeys(plan.offsets.contains).toMap
                _ <- EitherT(port.applyOffsets(group, plan.offsets))
                // The receipt says what each partition's offset *was*, and this is the only place that
                // knows: the token carries the proposed offsets and nothing else, so a plan read back out
                // of one has no `current` in it. Without this the wizard's receipt renders an em dash in
                // every "from" cell, on the one screen whose entire job is to say what moved where.
              } yield AuditedOutcome(
                value = plan.withCurrent(before),
                before = AuditOffsets.of(before),
                after = AuditOffsets.of(plan.offsets)
              )).value
            }
          )
        } yield applied).value

      private def requiresCommittedScope(scope: ResetScope, spec: ResetSpec): Boolean =
        scope.partitions.isEmpty && (spec match {
          case _: ResetSpec.ToOffsets => false
          case _ => true
        })

      /** Expands an empty partition set from explicit `ToOffsets` keys when supplied, or otherwise from the
        * live group description already fetched by `GroupPreconditions.existsAndEmpty`, rather than relying
        * on a stale background snapshot.
        */
      private def expandScope(scope: ResetScope, spec: ResetSpec, found: ConsumerGroup): ResetScope =
        if scope.partitions.nonEmpty then scope
        else
          spec match {
            case ResetSpec.ToOffsets(offsets) => ResetScope(scope.topic, offsets.keySet)
            case _ =>
              val partitions = found.subscriptions
                .filter(_.topic == scope.topic)
                .flatMap(_.partitions.map(state => TopicPartition(scope.topic, state.partition)))
                .toSet
              ResetScope(scope.topic, partitions)
          }

      /** Never clamp an approved target again: retention requires a new preview, not a different reset. */
      private def requireRetainedTargets(plan: ResetPlan, window: OffsetWindow): Either[KuiError, Unit] =
        Either.cond(
          plan.offsets.forall { (partition, target) =>
            !window.leaderless.contains(partition) &&
            window.begin.get(partition).exists(_.value <= target.value) &&
            window.end.get(partition).exists(_.value >= target.value)
          },
          (),
          ApplicationError.InvalidState(
            "reset targets are no longer within known retained offsets; preview the reset again"
          )
        )
    }

  /** A planner refusal, in the vocabulary the wire speaks. `KUI-INVALID-STATE` for everything the cluster's
    * own state caused, and validation for what the request got wrong.
    */
  private def refusalToError(refusal: ResetRefusal): KuiError = refusal match {
    case ResetRefusal.Leaderless(_) => ApplicationError.InvalidState(refusal.message)
    case ResetRefusal.NoPartitionsInScope => ApplicationError.Invalid(refusal.message, Nil)
    case ResetRefusal.UnknownPartition(_) => ApplicationError.Invalid(refusal.message, Nil)
    case ResetRefusal.NegativeResult(_) => ApplicationError.Invalid(refusal.message, Nil)
  }
}
