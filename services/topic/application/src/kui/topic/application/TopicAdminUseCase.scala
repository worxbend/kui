package kui.topic.application

import java.time.Instant

import cats.Functor
import cats.data.EitherT
import cats.effect.kernel.Temporal
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.{ApplicationError, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, TopicName}
import kui.security.Principal
import kui.security.audit.MutationAuditPolicy
import kui.topic.domain.*

/** A plan, and the token that authorises applying exactly it (ADR-045). */
final case class Planned[A](plan: A, token: String, expiresAt: Instant)

/** Topic administration: create, configure, grow, delete.
  *
  * ==Two shapes, and which operation gets which==
  *
  * [[create]] and [[alterConfig]] are one call each. Their effect is a function of their request — the
  * partitions, the replication factor and the settings are the numbers the operator typed — so ADR-045 §4
  * gives them nothing to preview that the form does not already say. They still go through [[MutationGuard]],
  * so they are still refused on a read-only cluster before a Kafka client is touched, and still audited.
  *
  * [[planPartitions]]/[[applyPartitions]] and [[planDelete]]/[[applyDelete]] are two calls each, and the
  * second takes **only** a token. Their effect is not a function of their request:
  *
  *   - a partition increase depends on how many partitions there are *now*, and it silently rewrites
  *     key-to-partition routing for every record produced from then on;
  *   - a delete depends on how many records are about to be lost and on whether the cluster's
  *     `auto.create.topics.enable` will bring the topic straight back.
  *
  * Neither of those is readable off the request, and only the server can compute them. There is no method
  * here that takes a target partition count or a topic name and destroys something in one hop.
  *
  * ==Why the plan phase also refuses a read-only cluster==
  *
  * Because a wizard that happily renders a plan the operator is not allowed to apply teaches them that the
  * refusal at the end is a bug. The honest moment to say "not on this cluster" is before they compose the
  * change. The plan is not a mutation and writes no audit record of its own; it borrows the same profile
  * lookup that the guard will use a moment later.
  */
trait TopicAdminUseCase[F[_]] {

  /** Create a topic and answer with what the cluster now reports it to be.
    *
    * Every mutating method here takes the `principal` the route verified, so that the audit record names the
    * person who asked rather than a constant chosen at wiring time. The planning methods do not: a plan
    * changes nothing and writes no audit record.
    */
  def create(principal: Principal, cluster: ClusterId, spec: NewTopicSpec): F[Either[KuiError, CreatedTopic]]

  /** Set and remove entries of a topic's dynamic configuration, and answer with the configuration as it
    * stands afterwards — read back rather than echoed, so a value the broker normalised (`604800000` for
    * `7d`) is the value the screen shows.
    */
  def alterConfig(
      principal: Principal,
      cluster: ClusterId,
      topic: TopicName,
      change: TopicConfigChange
  ): F[Either[KuiError, TopicConfigView]]

  /** Like [[alterConfig]], but preserves a failed post-write read-back as `Right(Left(error))` instead of
    * collapsing it to an empty configuration view.
    */
  def alterConfigWithReadBack(
      principal: Principal,
      cluster: ClusterId,
      topic: TopicName,
      change: TopicConfigChange
  )(using Functor[F]): F[Either[KuiError, Either[KuiError, TopicConfigView]]] =
    alterConfig(principal, cluster, topic, change).map(_.map(_.asRight[KuiError]))

  /** What raising the partition count to `target` would do. Changes nothing. */
  def planPartitions(
      cluster: ClusterId,
      topic: TopicName,
      target: Int
  ): F[Either[KuiError, Planned[PartitionPlan]]]

  /** Raise the partition count to exactly what the token names. */
  def applyPartitions(
      principal: Principal,
      cluster: ClusterId,
      topic: TopicName,
      token: String
  ): F[Either[KuiError, PartitionPlan]]

  /** What deleting this topic would destroy, and whether it would come straight back. Changes nothing. */
  def planDelete(cluster: ClusterId, topic: TopicName): F[Either[KuiError, Planned[DeletionPlan]]]

  /** Delete exactly the topic the token names. */
  def applyDelete(
      principal: Principal,
      cluster: ClusterId,
      topic: TopicName,
      token: String
  ): F[Either[KuiError, DeletionPlan]]
}

object TopicAdminUseCase {

  /** What a delete token and its audit record carry when the record count could not be read.
    *
    * A token has to carry *something* for the count, and the count is genuinely unknown — a leaderless
    * partition has no readable offsets. Writing the word rather than a zero is what stops "unknown" and
    * "empty" from becoming the same statement, and the receipt from claiming that an unreadable topic held no
    * records. An unknown count does not block a deletion: it is shown as unknown, never compared.
    */
  val UnknownRecords: String = "unknown"

  def make[F[_]: Temporal](
      admin: TopicAdmin[F],
      writer: TopicWriter[F],
      profiles: ClusterProfiles[F],
      guard: MutationGuard[F],
      tokens: TopicPlanToken[F],
      logger: StructuredLogger[F]
  ): TopicAdminUseCase[F] =
    make[F](admin, writer, profiles, guard, tokens, logger, TopicError.toKui)

  def make[F[_]: Temporal](
      admin: TopicAdmin[F],
      writer: TopicWriter[F],
      profiles: ClusterProfiles[F],
      guard: MutationGuard[F],
      tokens: TopicPlanToken[F],
      logger: StructuredLogger[F],
      /** How a `TopicError` reaches the wire. Defaults to [[TopicError.toKui]] via the 6-argument overload;
        * retained here for source and binary compatibility with explicit-mapper callers.
        */
      toKui: TopicError => KuiError
  ): TopicAdminUseCase[F] =
    new TopicAdminUseCase[F] {

      private def context(cluster: ClusterId, topic: TopicName): Map[String, String] =
        Map(
          "service.name" -> MutationGuard.ServiceName,
          "cluster.id" -> cluster.value,
          "topic" -> topic.value
        )

      private def ensureWritable(
          principal: Principal,
          cluster: ClusterId,
          kind: TopicMutation,
          topic: TopicName,
          detail: Map[String, String]
      ): EitherT[F, KuiError, Unit] =
        EitherT(
          guard.checkAndAuditWritable(principal, cluster, kind, topic.value, detail)(
            MutationGuard.checkWritable(profiles, cluster, kind)
          )
        )

      // ------------------------------------------------------------------------------------- create

      def create(
          principal: Principal,
          cluster: ClusterId,
          spec: NewTopicSpec
      ): F[Either[KuiError, CreatedTopic]] =
        guard
          .guard(
            principal,
            cluster,
            TopicMutation.Create,
            spec.name.value,
            Map(
              "partitions" -> spec.partitions.fold("broker default")(_.toString),
              "replicationFactor" -> spec.replicationFactor.fold("broker default")(_.toString),
              // The keys and not the values: a configuration value can be a password on a topic that
              // carries one, and an audit log is routinely more widely readable than the thing it
              // describes (ADR-023).
              "config" -> spec.config.keys.toList.sorted.mkString(",")
            )
          )(writer.create(cluster, spec))
          .flatMap {
            case Left(error) => error.asLeft[CreatedTopic].pure[F]
            case Right(_) =>
              // Read it back, so the receipt reports what the *broker* made rather than what was asked
              // for. A topic created with `partitions` absent inherits `num.partitions`, and the operator
              // has no other way to learn what that turned out to be. A failure here costs the two
              // numbers and not the create, which has already happened and must not be reported as
              // failed.
              admin
                .detail(cluster, spec.name)
                .attempt
                .flatMap {
                  case Right(Right(detail)) =>
                    CreatedTopic(
                      cluster,
                      spec.name,
                      Some(detail.summary.partitionCount),
                      detail.summary.replicationFactor
                    ).pure[F]
                  case Right(Left(error)) =>
                    MutationGuard
                      .safeLog(
                        logger.warn(context(cluster, spec.name))(
                          s"post-create detail read-back failed (${error.getClass.getSimpleName}: " +
                            s"${error.message}); returning requested values"
                        )
                      )
                      .as(CreatedTopic(cluster, spec.name, spec.partitions, None))
                  case Left(failure) =>
                    MutationGuard
                      .safeLog(
                        logger.warn(context(cluster, spec.name))(
                          "post-create detail read-back failed " +
                            s"(${MutationAuditPolicy.describeThrowable(failure)}); returning requested values"
                        )
                      )
                      .as(CreatedTopic(cluster, spec.name, spec.partitions, None))
                }
                .map(_.asRight[KuiError])
          }

      // -------------------------------------------------------------------------------- alter config

      def alterConfig(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName,
          change: TopicConfigChange
      ): F[Either[KuiError, TopicConfigView]] =
        alterConfigWithReadBack(principal, cluster, topic, change).map(
          _.map(_.getOrElse(TopicConfigView.Entries(Nil)))
        )

      override def alterConfigWithReadBack(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName,
          change: TopicConfigChange
      )(using Functor[F]): F[Either[KuiError, Either[KuiError, TopicConfigView]]] =
        guard
          .guard(
            principal,
            cluster,
            TopicMutation.AlterConfig,
            topic.value,
            Map(
              "set" -> change.set.keys.toList.sorted.mkString(","),
              "remove" -> change.remove.toList.sorted.mkString(",")
            )
          )(writer.alterConfig(cluster, topic, change))
          .flatMap {
            case Left(error) => error.asLeft[Either[KuiError, TopicConfigView]].pure[F]
            case Right(_) =>
              admin
                .config(cluster, topic)
                .attempt
                .flatMap {
                  case Right(Right(view)) => view.asRight[KuiError].asRight[KuiError].pure[F]
                  // The change was made. Failing the response now would tell the operator their edit did
                  // not happen, which is false and would have them make it a second time. Surface the
                  // read-back failure inside `Right(Left(_))` so section-based routes can render
                  // `Section.Unavailable` instead of fabricating an empty configuration view.
                  case Right(Left(error)) =>
                    MutationGuard
                      .safeLog(
                        logger.warn(context(cluster, topic))(
                          s"post-alter config read-back failed (${error.getClass.getSimpleName}: " +
                            s"${error.message}); returning unavailable configuration view"
                        )
                      )
                      .as(toKui(error).asLeft[TopicConfigView].asRight[KuiError])
                  case Left(failure) =>
                    val described = MutationAuditPolicy.describeThrowable(failure)
                    MutationGuard
                      .safeLog(
                        logger.warn(context(cluster, topic))(
                          s"post-alter config read-back failed ($described); " +
                            "returning unavailable configuration view"
                        )
                      )
                      .as(
                        InfrastructureError
                          .Unreachable("kafka", described)
                          .asLeft[TopicConfigView]
                          .asRight[KuiError]
                      )
                }
          }

      // ---------------------------------------------------------------------------------- partitions

      def planPartitions(
          cluster: ClusterId,
          topic: TopicName,
          target: Int
      ): F[Either[KuiError, Planned[PartitionPlan]]] =
        (for {
          _ <- EitherT(MutationGuard.checkWritable(profiles, cluster, TopicMutation.IncreasePartitions))
          detail <- EitherT(admin.detail(cluster, topic)).leftMap(toKui)
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          plan <- EitherT.fromEither[F](
            PartitionPlan.of(topic, detail.summary.partitionCount, target, now)
          )
          expiresAt = now.plus(TopicPlanToken.Ttl)
          token <- EitherT.liftF(
            tokens.mint(cluster, topic, TopicMutation.IncreasePartitions, plan.target.toString, expiresAt)
          )
          _ <- EitherT.liftF(
            MutationGuard.safeLog(
              logger.info(context(cluster, topic))(
                s"planned a partition increase from ${plan.current} to ${plan.target}"
              )
            )
          )
        } yield Planned(plan, token, expiresAt)).value

      def applyPartitions(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName,
          token: String
      ): F[Either[KuiError, PartitionPlan]] =
        (for {
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          signed <- EitherT(tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, token, now))
          target <- EitherT.fromEither[F](
            signed.toIntOption.toRight[KuiError](
              ApplicationError.Invalid("this confirmation does not name a partition count", Nil)
            )
          )
          _ <- ensureWritable(
            principal,
            cluster,
            TopicMutation.IncreasePartitions,
            topic,
            Map("to" -> target.toString)
          )
          // Re-planned against the cluster as it is *now*, not as it was when the plan was rendered.
          // The count can have moved in the five minutes the token is valid for, and a token that named
          // twelve must not be applied to a topic that has since been grown to sixteen: the re-plan
          // refuses that, because `PartitionPlan.of` requires a strict increase.
          detail <- EitherT(admin.detail(cluster, topic)).leftMap(toKui)
          plan <- EitherT.fromEither[F](
            PartitionPlan.of(topic, detail.summary.partitionCount, target, now)
          )
          _ <- EitherT(
            guard.guard(
              principal,
              cluster,
              TopicMutation.IncreasePartitions,
              topic.value,
              Map("from" -> plan.current.toString, "to" -> plan.target.toString)
            )(writer.increasePartitions(cluster, topic, plan.target))
          )
        } yield plan).value

      // -------------------------------------------------------------------------------------- delete

      def planDelete(cluster: ClusterId, topic: TopicName): F[Either[KuiError, Planned[DeletionPlan]]] =
        (for {
          _ <- EitherT(MutationGuard.checkWritable(profiles, cluster, TopicMutation.Delete))
          detail <- EitherT(admin.detail(cluster, topic)).leftMap(toKui)
          autoCreate <- EitherT.liftF(writer.autoCreateEnabled(cluster))
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          plan = DeletionPlan.of(
            topic,
            detail.summary.partitionCount,
            detail.summary.messageCount,
            autoCreate,
            now
          )
          expiresAt = now.plus(TopicPlanToken.Ttl)
          approval <- EitherT.fromEither[F](DeleteApproval.of(detail, plan))
          token <- EitherT.liftF(
            tokens.mint(cluster, topic, TopicMutation.Delete, approval.render, expiresAt)
          )
          _ <- EitherT.liftF(
            MutationGuard.safeLog(
              logger.info(context(cluster, topic))(
                s"planned a delete of ${plan.partitions} partition(s), ${plan.warnings.size} warning(s)"
              )
            )
          )
        } yield Planned(plan, token, expiresAt)).value

      def applyDelete(
          principal: Principal,
          cluster: ClusterId,
          topic: TopicName,
          token: String
      ): F[Either[KuiError, DeletionPlan]] =
        (for {
          now <- EitherT.liftF(Temporal[F].realTimeInstant)
          signed <- EitherT(tokens.verify(cluster, topic, TopicMutation.Delete, token, now))
          // A token from before `delete-v3` verifies (same key, same subject) and then fails to parse
          // here, which is the same answer as a changed precondition: preview again. Such tokens expire
          // within `TopicPlanToken.Ttl` anyway.
          approved <- EitherT.fromEither[F](DeleteApproval.parse(signed).toRight(preconditionsChanged))
          _ <- ensureWritable(
            principal,
            cluster,
            TopicMutation.Delete,
            topic,
            Map(
              "partitions" -> approved.partitions.toString,
              "records" -> renderRecords(approved.plannedRecords),
              "autoCreateEnabled" -> approved.autoCreate.wire
            )
          )
          detail <- EitherT(admin.detail(cluster, topic)).leftMap(toKui)
          autoCreate <- EitherT.liftF(writer.autoCreateEnabled(cluster))
          // Recomputed rather than replayed from the token, so the receipt and the audit record report
          // what was actually deleted — a busy topic will have taken more records since the preview.
          plan = DeletionPlan.of(
            topic,
            detail.summary.partitionCount,
            detail.summary.messageCount,
            autoCreate,
            now
          )
          current <- EitherT.fromEither[F](DeleteApproval.of(detail, plan))
          _ <- EitherT.cond[F](current.sameBinding(approved), (), preconditionsChanged)
          _ <- EitherT(
            guard.guard(
              principal,
              cluster,
              TopicMutation.Delete,
              topic.value,
              deletionAudit(plan, approved)
            )(writer.deleteById(cluster, topic, current.topicId))
          )
        } yield plan).value
    }

  private enum AutoCreateBinding(val wire: String) {
    case Enabled extends AutoCreateBinding("true")
    case Disabled extends AutoCreateBinding("false")
    case Unknown extends AutoCreateBinding(UnknownRecords)
  }

  private object AutoCreateBinding {
    given CanEqual[AutoCreateBinding, AutoCreateBinding] = CanEqual.derived

    def from(value: Option[Boolean]): AutoCreateBinding = value match {
      case Some(true) => Enabled
      case Some(false) => Disabled
      case None => Unknown
    }

    def parse(raw: String): Option[AutoCreateBinding] = raw match {
      case "true" => Some(Enabled)
      case "false" => Some(Disabled)
      case UnknownRecords => Some(Unknown)
      case _ => None
    }
  }

  /** What the receipt and the audit record say about a deletion.
    *
    * `records` is what was deleted, recomputed at apply. When it differs from the count the operator was
    * shown, the shown count is recorded beside it as `plannedRecords`, so an audit reader can see that the
    * topic took traffic between preview and confirmation rather than wondering which number is wrong.
    */
  private def deletionAudit(plan: DeletionPlan, approved: DeleteApproval): Map[String, String] = {
    val records = renderRecords(plan.records)
    val planned = renderRecords(approved.plannedRecords)

    Map(
      "partitions" -> plan.partitions.toString,
      "records" -> records,
      "autoCreateEnabled" -> AutoCreateBinding.from(plan.autoCreateEnabled).wire
    ) ++ Option.when(planned != records)("plannedRecords" -> planned)
  }

  private def renderRecords(records: Option[Long]): String = records.fold(UnknownRecords)(_.toString)

  private def parsePlannedRecords(raw: String): Option[Option[Long]] =
    if raw == UnknownRecords then Some(None)
    else raw.toLongOption.filter(_ >= 0L).map(Some(_))

  /** The detail a delete token signs: `delete-v3;<topicId>;<partitions>;<autoCreate>;<plannedRecords>`.
    *
    * ==What binds and what is only carried==
    *
    * The first three fields after the version are the **binding**, and a confirmation is refused unless the
    * topic still matches them:
    *
    *   - `topicId` pins the incarnation the operator previewed. A topic deleted and recreated under the same
    *     name has a new id, so a token for the old one cannot destroy the new one, and `deleteById` refuses
    *     at the broker as well;
    *   - `partitions` is the shape the preview showed;
    *   - `autoCreate` is whether the preview warned that the name would come straight back.
    *
    * `plannedRecords` is **carried, never compared**. It exists so the audit record can say what the operator
    * was shown. Binding it — or, as `delete-v2` did, every partition's exact offset range — made deletion
    * impossible on any topic with producer traffic: every record produced between preview and confirmation
    * moved the range, every retry was re-planned and refused again, and the ranges bought no safety that the
    * topic id does not already give. Records written after the confirmation are lost under any scheme.
    *
    * A topic whose offsets cannot be read (a leaderless partition) is previewed with an unknown record count
    * and the [[UnknownRecords]] marker, rather than refused: the identity and the partition count are still
    * known, and they are all a deletion needs to be confirmed safely.
    */
  final private case class DeleteApproval(
      topicId: String,
      partitions: Int,
      autoCreate: AutoCreateBinding,
      plannedRecords: Option[Long]
  ) {

    def render: String =
      List(
        DeleteApproval.Version,
        topicId,
        partitions.toString,
        autoCreate.wire,
        renderRecords(plannedRecords)
      ).mkString(DeleteApproval.Separator)

    /** Whether `other` names the same topic incarnation, shape and auto-create state. */
    def sameBinding(other: DeleteApproval): Boolean =
      topicId == other.topicId && partitions == other.partitions && autoCreate == other.autoCreate
  }

  private object DeleteApproval {

    val Version: String = "delete-v3"
    val Separator: String = ";"

    /** Kafka's sentinel UUID (`Uuid.ZERO_UUID.toString`), representing an absent topic identity. */
    private val ZeroTopicId: String = "AAAAAAAAAAAAAAAAAAAAAA"

    private def isValidTopicId(raw: String): Boolean =
      raw.nonEmpty &&
        raw != ZeroTopicId &&
        !raw.exists(c => c == ';' || c == '|' || Character.isISOControl(c))

    /** The approval for `plan` over `detail`, or a refusal when the topic cannot be safely identified. */
    def of(detail: TopicDetail, plan: DeletionPlan): Either[KuiError, DeleteApproval] =
      for {
        id <- detail.topicId
          .filter(isValidTopicId)
          .toRight[KuiError](
            ApplicationError.InvalidState(
              "topic identity is unavailable; deletion cannot be safely confirmed"
            )
          )
        _ <- Either.cond(
          plan.partitions > 0 && detail.partitions.nonEmpty && detail.partitions.size == plan.partitions,
          (),
          unknownPartitions
        )
        _ <- Either.cond(plan.records.forall(_ >= 0L), (), preconditionsChanged)
      } yield DeleteApproval(
        topicId = id,
        partitions = plan.partitions,
        autoCreate = AutoCreateBinding.from(plan.autoCreateEnabled),
        plannedRecords = plan.records
      )

    /** The signed detail back as an approval. `None` for anything that is not exactly a `delete-v3` line,
      * including every token minted before it.
      */
    def parse(signed: String): Option[DeleteApproval] =
      signed.split(Separator, -1).toList match {
        case Version :: topicId :: partitions :: autoCreate :: plannedRecords :: Nil
            if isValidTopicId(topicId) =>
          for {
            count <- partitions.toIntOption.filter(_ > 0)
            binding <- AutoCreateBinding.parse(autoCreate)
            records <- parsePlannedRecords(plannedRecords)
          } yield DeleteApproval(topicId, count, binding, records)
        case _ => None
      }
  }

  private val preconditionsChanged: KuiError =
    ApplicationError.InvalidState("topic deletion preconditions changed; preview the deletion again")

  private val unknownPartitions: KuiError =
    ApplicationError.InvalidState("topic partitions are unavailable; preview the deletion again")
}
