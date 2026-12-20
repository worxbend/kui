package kui.consumer.application

import scala.util.control.NonFatal

import cats.effect.kernel.Temporal
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.consumer.domain.AuditOffsets
import kui.kernel.ClusterId
import kui.kernel.error.{ErrorCode, KuiError}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationKind, MutationOutcome, MutationRecord}

/** Result of a guarded consumer mutation paired with the before/after offset maps to audit.
  *
  * Carrying the offset maps out of the guarded operation lets use cases run Kafka preconditions inside
  * [[MutationGuard.guardAudited]] rather than before it — so read-only refusal and audit recording always
  * happen before any Kafka client call.
  */
final case class AuditedOutcome[A](
    value: A,
    before: Map[String, Long] = Map.empty,
    after: Map[String, Long] = Map.empty
)

/** This service's three mutations, out of the shared vocabulary.
  *
  * `kui.security.audit.MutationKind` is the whole of KUI's classification, across every service, and these
  * are the three cases that belong to consumer groups. There used to be a second enum here with the same
  * three names and the same three operation strings; it was removed, because two enums spelling one
  * classification is how an audit trail comes to have two vocabularies.
  *
  * The list is still declared, because the contract suite's "enumerate every endpoint and assert each one is
  * classified" test reads it.
  */
object ConsumerMutations {
  val All: List[MutationKind] =
    List(MutationKind.ResetOffsets, MutationKind.DeleteOffsets, MutationKind.DeleteGroup)
}

/** The only way a mutation happens in this service (ADR-047).
  *
  * M4 ships an offset reset before read-only mode, RBAC and the audit topic exist — M5 and M6 build those.
  * This is the substitute that ships *with* the operation rather than after it, and it is three things at
  * once: the read-only refusal, the audit record, and the snapshot invalidation that stops the next read from
  * serving the pre-mutation state.
  */
trait MutationGuard[F[_]] {

  /** Wraps one mutation.
    *
    * The order matters and is tested:
    *
    *   1. resolve the cluster's profile;
    *   2. if it is read-only, refuse with `KUI-READ-ONLY` **without touching the Kafka client**, and record
    *      the refusal — an attempt to change a read-only cluster is exactly the kind of thing an audit trail
    *      exists to have noticed;
    *   3. run the operation;
    *   4. record the outcome — always, including on failure and on cancellation;
    *   5. invalidate the snapshot on success.
    */
  def guard[A](
      principal: Principal,
      cluster: ClusterId,
      kind: MutationKind,
      resource: String,
      before: Map[String, Long],
      after: Map[String, Long]
  )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]]

  /** Wraps one mutation whose before/after offset snapshots are computed inside `op`.
    *
    * Read-only refusal and audit recording happen before `op` runs, so Kafka preconditions never touch a
    * read-only cluster and failed preconditions are still audited.
    */
  def guardAudited[A](
      principal: Principal,
      cluster: ClusterId,
      kind: MutationKind,
      resource: String
  )(op: F[Either[KuiError, AuditedOutcome[A]]]): F[Either[KuiError, A]]
}

object MutationGuard {

  /** Isolates operational or fallback logging so neither an `F`-raised logging failure nor a synchronous
    * throw from a broken logger can abort a valid mutation or replace its original result.
    */
  private[application] def safeLog[F[_]: Temporal](effect: => F[Unit]): F[Unit] =
    Temporal[F].unit.flatMap { _ =>
      val fa =
        try effect
        catch {
          case NonFatal(_) => Temporal[F].unit
        }
      fa.handleError(_ => ())
    }

  def make[F[_]: Temporal](
      profiles: ClusterProfileSource[F],
      audit: AuditSink[F],
      snapshots: GroupSnapshots[F],
      logger: StructuredLogger[F]
  ): MutationGuard[F] =
    new MutationGuard[F] {

      def guard[A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          before: Map[String, Long],
          after: Map[String, Long]
      )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]] =
        execute(principal, cluster, kind, resource, defaultBefore = before, defaultAfter = after)(
          op.map(_.map(AuditedOutcome(_, before, after)))
        )

      def guardAudited[A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String
      )(op: F[Either[KuiError, AuditedOutcome[A]]]): F[Either[KuiError, A]] =
        execute(principal, cluster, kind, resource, defaultBefore = Map.empty, defaultAfter = Map.empty)(op)

      private def execute[A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          defaultBefore: Map[String, Long],
          defaultAfter: Map[String, Long]
      )(op: F[Either[KuiError, AuditedOutcome[A]]]): F[Either[KuiError, A]] = {
        val safeResource = LogSanitizer.sanitize(resource)
        val context = Map(
          "service.name" -> ConsumerService.Id.value,
          "cluster.id" -> cluster.value,
          "operation" -> kind.operation,
          "resource" -> safeResource
        )

        def write(
            outcome: MutationOutcome,
            reason: Option[String],
            before: Map[String, Long],
            after: Map[String, Long]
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
                    kind = kind,
                    resource = resource,
                    // The one operation in KUI with a real scalar before and after: the offsets a group
                    // was committed at, and the offsets it is committed at now.
                    before = AuditOffsets.render(before),
                    after = AuditOffsets.render(after),
                    outcome = outcome,
                    detail = reason.map("reason" -> _).toMap
                  )
                )
              }
              // The sink never fails the operation it is recording. A sink that could would one day
              // refuse an offset reset because a log disk was full, and the operator's cluster
              // matters more than KUI's bookkeeping. The clock read is inside the guard too, and the
              // fallback log line is itself guarded: a failing logger must not replace the mutation's
              // own result or its original error.
              .handleErrorWith(failure =>
                safeLog(
                  logger.error(context)(
                    s"the audit record could not be written (${MutationAuditPolicy.describeThrowable(failure)})"
                  )
                )
              )
          }

        profiles.profileOf(cluster).flatMap {
          case Left(error) =>
            write(
              MutationOutcome.Failed,
              Some(s"${error.code.wire}: ${error.message}"),
              defaultBefore,
              defaultAfter
            ).as(error.asLeft[A])

          case Right(profile) if profile.readOnly =>
            val refusal = MutationAuditPolicy.readOnlyRefusal(profile.displayName, kind.operation)

            safeLog(logger.info(context)("refused: the cluster is read-only")) >>
              write(
                MutationOutcome.Refused,
                Some(s"${refusal.code.wire}: ${refusal.message}"),
                defaultBefore,
                defaultAfter
              ).as(refusal.asLeft[A])

          case Right(_) =>
            Temporal[F].uncancelable { poll =>
              // Only `poll(op)` is cancelable. Once Kafka may have applied the mutation — whether `op`
              // returned a value, returned a typed error, or raised — the audit write and the snapshot
              // invalidation run uncancelably and exactly once, so cancellation cannot drop the audit
              // trail of an applied change or leave the next read serving the pre-mutation state.
              // Kafka gives no guarantee that a cancelled write was *not* applied, and a record that
              // claimed either would be a lie; `Unknown` tells an operator to go and look.
              poll(op)
                .onCancel(
                  write(
                    MutationOutcome.Unknown,
                    Some("the operation was cancelled after the request was sent"),
                    defaultBefore,
                    defaultAfter
                  )
                )
                .attempt
                .flatMap {
                  case Left(failure) =>
                    write(
                      MutationOutcome.Failed,
                      Some(s"${ErrorCode.Internal.wire}: ${MutationAuditPolicy.describeThrowable(failure)}"),
                      defaultBefore,
                      defaultAfter
                    ) >> Temporal[F].raiseError[Either[KuiError, A]](failure)

                  case Right(Right(audited)) =>
                    write(MutationOutcome.Succeeded, None, audited.before, audited.after) >>
                      snapshots
                        .invalidate(cluster, s"${kind.operation} on $safeResource")
                        .handleErrorWith(failure =>
                          safeLog(
                            logger.warn(context)(
                              "post-mutation consumer-group snapshot invalidation failed " +
                                s"(${MutationAuditPolicy.describeThrowable(failure)})"
                            )
                          )
                        )
                        .as(audited.value.asRight[KuiError])

                  case Right(Left(error)) =>
                    val outcome = MutationAuditPolicy.outcomeFor(error)

                    write(
                      outcome,
                      Some(s"${error.code.wire}: ${error.message}"),
                      defaultBefore,
                      defaultAfter
                    ).as(error.asLeft[A])
                }
            }
        }
      }
    }
}
