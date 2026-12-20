package kui.topic.application

import scala.annotation.unused
import scala.util.control.NonFatal

import cats.effect.kernel.Temporal
import cats.effect.syntax.all.*
import cats.syntax.all.*
import cats.{Functor, Monad}
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationKind, MutationOutcome, MutationRecord}
import kui.topic.domain.{ClusterProfiles, TopicError, TopicMutation}

/** The only way this service changes a cluster (ADR-047).
  *
  * M5 ships KUI's first *topic* mutations — create, configure, add partitions, delete — into a product that
  * has no authentication and no global read-only mode. ADR-047 says they may not ship bare, and names the
  * three things that arrive with them. All three are here:
  *
  *   1. the per-cluster `readOnly` refusal — `KUI-READ-ONLY`, decided **before any Kafka client is touched**,
  *      which on this path means before the admin pool is asked for a client, before a `NewTopic` is built
  *      and before a single byte reaches a broker;
  *   2. the audit record — exactly one per attempt, successful or not, through `AuditSink[F]`;
  *   3. the [[kui.topic.domain.TopicMutation]] marker, which is a parameter of [[guard]] rather than a
  *      convention, so a mutation added without a classification does not compile.
  *
  * The message and consumer services carry the same guard over the same port, and the three are deliberately
  * separate objects rather than one shared one: rule A11 forbids either service seeing another's application
  * layer, and the thing that must not drift — the record, the outcome vocabulary and the port — is declared
  * once in `libs/security-core`, which is where all three read it from.
  *
  * ==Why a successful mutation invalidates the snapshot==
  *
  * The topic list is served from a per-cluster snapshot refreshed on a timer. Without this, an operator who
  * creates a topic is sent back to a list that will not contain it for up to a minute, and the obvious
  * conclusion — that the create silently failed — is wrong and unfalsifiable from the screen. So a successful
  * mutation asks for a re-scrape. It is a request, not a wait: the refresh runs on its own fiber and the
  * response does not depend on it, because a create that blocked on a scrape of a ten-thousand-topic cluster
  * would take the scrape's latency for a fact the operator already knows.
  */
trait MutationGuard[F[_]] {

  /** Wraps one mutation. The order is fixed and tested:
    *
    *   1. resolve the cluster's profile — a cluster this deployment does not have is `KUI-CLUSTER-NOT-FOUND`
    *      and is recorded, because an attempt to change a cluster that is not there is worth having noticed;
    *   1. if the profile says read-only, refuse and record the refusal, without running `op` at all;
    *   1. run `op`;
    *   1. record the outcome — always, including on failure and on cancellation;
    *   1. on success, ask for the cluster's topics to be re-scraped.
    *
    * @param principal
    *   who is doing this, as the gateway signed it and this service verified it. It is a parameter of the
    *   call rather than of [[MutationGuard.make]] because it is a property of the request in flight, and a
    *   guard built once at start-up cannot know it. Until authentication exists every request arrives as
    *   `Principal.Anonymous`, which is an honest record of a deployment with no login.
    * @param resource
    *   what was operated on, in the shape an operator recognises: `orders.v1`.
    * @param detail
    *   short strings worth recording — the partition count a topic was created with, the settings that were
    *   changed. **Never a credential**: an audit log is routinely more widely readable than the thing it
    *   describes.
    */
  def guard[A](
      principal: Principal,
      cluster: ClusterId,
      kind: TopicMutation,
      resource: String,
      detail: Map[String, String] = Map.empty
  )(op: F[Either[TopicError, A]]): F[Either[KuiError, A]]

  /** Checks whether `cluster` exists and accepts writes for `kind`, emitting the ADR-047 audit record and
    * returning the refusal when it does not, and returning `Right(())` without auditing when writable.
    *
    * Defaults to checking via `fallback` and delegating refusals through [[guard]] for source/binary
    * compatibility with custom `MutationGuard` implementations; [[MutationGuard.make]] overrides this to use
    * a single profile lookup so a concurrent profile change cannot misclassify a refusal or its audit
    * outcome.
    */
  private[application] def checkAndAuditWritable(
      principal: Principal,
      cluster: ClusterId,
      kind: TopicMutation,
      resource: String,
      detail: Map[String, String] = Map.empty
  )(
      fallback: => F[Either[KuiError, Unit]]
  )(using Monad[F]): F[Either[KuiError, Unit]] =
    fallback.flatMap {
      case Right(()) => ().asRight[KuiError].pure[F]
      case Left(refusal) =>
        guard[Unit](principal, cluster, kind, resource, detail)(
          TopicError.Rejected(refusal.message).asLeft[Unit].pure[F]
        )
    }
}

object MutationGuard {

  /** The result of assessing whether a cluster exists and accepts writes. */
  private[application] enum WriteAccess {
    case Writable
    case ReadOnly(clusterName: String)
    case ClusterNotFound
  }

  private[application] object WriteAccess {
    given CanEqual[WriteAccess, WriteAccess] = CanEqual.derived
  }

  /** The log context every line this guard writes carries, so an operator can grep one operation out of a
    * busy service.
    */
  val ServiceName: String = "kui-topic"

  /** The audit vocabulary for each of this service's mutations.
    *
    * A total function over the domain's enum rather than a map, so a fifth mutation added to
    * [[kui.topic.domain.TopicMutation]] fails to compile here instead of writing audit records under a
    * silently missing kind.
    */
  def kindOf(mutation: TopicMutation): MutationKind = mutation match {
    case TopicMutation.Create => MutationKind.CreateTopic
    case TopicMutation.AlterConfig => MutationKind.AlterTopicConfig
    case TopicMutation.IncreasePartitions => MutationKind.IncreasePartitions
    case TopicMutation.Delete => MutationKind.DeleteTopic
  }

  /** Resolves whether `cluster` exists and accepts writes. */
  private[application] def assessWriteAccess[F[_]: Functor](
      profiles: ClusterProfiles[F],
      cluster: ClusterId
  ): F[WriteAccess] =
    profiles.get(cluster).map {
      case None => WriteAccess.ClusterNotFound
      case Some(profile) if profile.readOnly => WriteAccess.ReadOnly(profile.name)
      case Some(_) => WriteAccess.Writable
    }

  /** Checks whether `cluster` exists and accepts writes for `kind`.
    *
    * Shared between [[MutationGuard]] (immediately before a write) and [[TopicAdminUseCase]] (before
    * rendering a plan that could never be applied) so cluster-not-found and read-only refusals stay aligned.
    */
  private[application] def checkWritable[F[_]: Functor](
      profiles: ClusterProfiles[F],
      cluster: ClusterId,
      kind: TopicMutation
  ): F[Either[KuiError, Unit]] =
    assessWriteAccess(profiles, cluster).map {
      case WriteAccess.Writable => ().asRight[KuiError]
      case WriteAccess.ReadOnly(clusterName) =>
        MutationAuditPolicy.readOnlyRefusal(clusterName, kind.operation).asLeft[Unit]
      case WriteAccess.ClusterNotFound =>
        ApplicationError
          .NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)
          .asLeft[Unit]
    }

  /** Isolates operational and fallback logging so neither an `F`-raised logging failure nor a synchronous
    * throw from a broken logger can abort a valid plan, refusal, or committed mutation.
    */
  private[application] def safeLog[F[_]: Temporal](write: => F[Unit]): F[Unit] =
    Temporal[F].unit.flatMap { _ =>
      Either
        .catchNonFatal(write)
        .fold(_ => Temporal[F].unit, _.recover { case NonFatal(_) => () })
    }

  def make[F[_]: Temporal](
      profiles: ClusterProfiles[F],
      snapshots: TopicSnapshots[F],
      audit: AuditSink[F],
      logger: StructuredLogger[F]
  ): MutationGuard[F] =
    make[F](profiles, snapshots, audit, logger, TopicError.toKui)

  def make[F[_]: Temporal](
      profiles: ClusterProfiles[F],
      snapshots: TopicSnapshots[F],
      audit: AuditSink[F],
      logger: StructuredLogger[F],
      /** How a `TopicError` reaches the wire. Defaults to [[TopicError.toKui]] via the 4-argument overload;
        * retained here for source and binary compatibility with explicit-mapper callers.
        */
      toKui: TopicError => KuiError
  ): MutationGuard[F] =
    new MutationGuard[F] {

      private def logContext(
          cluster: ClusterId,
          kind: TopicMutation,
          resource: String
      ): Map[String, String] =
        Map(
          "service.name" -> ServiceName,
          "cluster.id" -> cluster.value,
          "operation" -> kind.operation,
          "resource" -> resource
        )

      private def writeRecord(
          principal: Principal,
          cluster: ClusterId,
          kind: TopicMutation,
          resource: String,
          detail: Map[String, String],
          context: Map[String, String],
          outcome: MutationOutcome,
          extra: Map[String, String]
      ): F[Unit] =
        // Uncancelable as a whole: a refusal or outcome that has been decided is recorded exactly once,
        // whatever happens to the request fiber while the sink is writing.
        Temporal[F].uncancelable { _ =>
          Temporal[F].realTimeInstant
            .flatMap { at =>
              audit.record(
                MutationRecord(
                  at = at,
                  principal = principal,
                  cluster = cluster,
                  kind = kindOf(kind),
                  resource = resource,
                  // These four operations have no scalar "before" and "after": what a create replaces
                  // is nothing, and what a configuration change replaced is a set of keys, which goes
                  // in `detail` where it can be read. Saying `None` is the honest answer and is
                  // different from saying the value was empty.
                  before = None,
                  after = None,
                  outcome = outcome,
                  detail = detail ++ extra
                )
              )
            }
            // The sink never fails the operation it is recording. A sink that could would one day
            // refuse a topic delete because a log disk was full, and the operator's cluster matters
            // more than KUI's bookkeeping. The clock read is inside the guard too, the failure is
            // described rather than dumped (a raw throwable can carry credentials), and the fallback
            // log line is itself guarded so a failing logger cannot replace the mutation's result.
            .handleErrorWith(failure =>
              safeLog(
                logger.error(context)(
                  s"the audit record could not be written (${MutationAuditPolicy.describeThrowable(failure)})"
                )
              )
            )
        }

      private def auditNonWritable[A](
          principal: Principal,
          cluster: ClusterId,
          kind: TopicMutation,
          resource: String,
          detail: Map[String, String],
          access: WriteAccess.ReadOnly | WriteAccess.ClusterNotFound.type
      ): F[Either[KuiError, A]] = {
        val context = logContext(cluster, kind, resource)
        access match {
          case WriteAccess.ReadOnly(clusterName) =>
            val refusal = MutationAuditPolicy.readOnlyRefusal(clusterName, kind.operation)
            Temporal[F].uncancelable { _ =>
              safeLog(logger.info(context)("refused: the cluster is read-only")) >>
                writeRecord(
                  principal,
                  cluster,
                  kind,
                  resource,
                  detail,
                  context,
                  MutationOutcome.Refused,
                  Map("reason" -> refusal.message)
                ).as(refusal.asLeft[A])
            }

          case WriteAccess.ClusterNotFound =>
            val missing: KuiError =
              ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)
            writeRecord(
              principal,
              cluster,
              kind,
              resource,
              detail,
              context,
              MutationOutcome.Failed,
              Map("reason" -> s"${missing.code.wire}: ${missing.message}")
            ).as(missing.asLeft[A])
        }
      }

      override private[application] def checkAndAuditWritable(
          principal: Principal,
          cluster: ClusterId,
          kind: TopicMutation,
          resource: String,
          detail: Map[String, String]
      )(
          @unused fallback: => F[Either[KuiError, Unit]]
      )(using Monad[F]): F[Either[KuiError, Unit]] =
        assessWriteAccess(profiles, cluster).flatMap {
          case WriteAccess.Writable => ().asRight[KuiError].pure[F]
          case nonWritable: (WriteAccess.ReadOnly | WriteAccess.ClusterNotFound.type) =>
            auditNonWritable[Unit](principal, cluster, kind, resource, detail, nonWritable)
        }

      def guard[A](
          principal: Principal,
          cluster: ClusterId,
          kind: TopicMutation,
          resource: String,
          detail: Map[String, String]
      )(op: F[Either[TopicError, A]]): F[Either[KuiError, A]] = {
        val context = logContext(cluster, kind, resource)

        def write(outcome: MutationOutcome, extra: Map[String, String]): F[Unit] =
          writeRecord(principal, cluster, kind, resource, detail, context, outcome, extra)

        assessWriteAccess(profiles, cluster).flatMap {
          case nonWritable: (WriteAccess.ReadOnly | WriteAccess.ClusterNotFound.type) =>
            auditNonWritable[A](principal, cluster, kind, resource, detail, nonWritable)

          case WriteAccess.Writable =>
            Temporal[F].uncancelable { poll =>
              // Only `poll(op)` is cancelable. Once Kafka may have applied the mutation — whether `op`
              // returned a value, returned a typed error, or raised — the audit write and the post-mutation
              // snapshot refresh request run uncancelably so cancellation cannot drop the audit trail.
              // Kafka gives no guarantee that a cancelled `deleteTopics` was *not* applied, so a
              // cancellation during `op` records `Unknown`, which is the only honest claim this arm can
              // make.
              poll(op)
                .onCancel(
                  write(
                    MutationOutcome.Unknown,
                    Map("reason" -> "the operation was cancelled after the request was sent")
                  )
                )
                .attempt
                .flatMap {
                  case Left(failure) =>
                    write(
                      MutationOutcome.Failed,
                      Map(
                        "reason" ->
                          s"${ErrorCode.Internal.wire}: ${MutationAuditPolicy.describeThrowable(failure)}"
                      )
                    ) >> Temporal[F].raiseError[Either[KuiError, A]](failure)

                  case Right(Right(value)) =>
                    write(MutationOutcome.Succeeded, Map.empty) >>
                      snapshots
                        .requestRefresh(cluster)
                        // A refresh that cannot be scheduled, or a logger that cannot say so, must not
                        // turn a mutation Kafka has applied into an error.
                        .handleErrorWith(failure =>
                          safeLog(
                            logger.warn(context)(
                              "post-mutation topic snapshot refresh could not be scheduled " +
                                s"(${MutationAuditPolicy.describeThrowable(failure)})"
                            )
                          ).as(false)
                        )
                        .as(value.asRight[KuiError])

                  case Right(Left(error)) =>
                    val wire = toKui(error)
                    val outcome = MutationAuditPolicy.outcomeFor(wire)

                    write(outcome, Map("reason" -> s"${wire.code.wire}: ${wire.message}")).as(wire.asLeft[A])
                }
            }
        }
      }
    }
}
