package kui.connect.application

import scala.annotation.unused
import scala.util.control.NonFatal

import cats.Monad
import cats.effect.kernel.Temporal
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.connect.domain.{ConnectWorkerPort, ConnectorOperation}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, ConnectName, ConnectorName}
import kui.security.Principal
import kui.security.audit.{MutationAuditPolicy, MutationOutcome}

/** The only way a mutation happens in this service (ADR-047).
  *
  * ==It is the consumer service's guard, through the alerts service's copy of it==
  *
  * Four services implement this classification and they used to disagree about one case, which is the case
  * this service copies deliberately: a **cancelled** mutation is `MutationOutcome.Unknown`. `AuditSink`'s own
  * words for why — "Kafka gives no guarantee that it was not applied, so a record claiming either would be a
  * lie" — were written about a Kafka write, and they survive the move to an HTTP call to a Connect worker
  * unchanged, in fact more strongly: a cancellation lands between the request going out and the `202` coming
  * back, and the worker has very often already accepted it. A record saying `Failed` would tell an incident
  * review that a connector was never restarted when it may well have been. The topic and message services
  * wrote `Failed` here and W6-A1 repaired both; this is not a third.
  *
  * ==The order, and it is asserted rather than described==
  *
  *   1. resolve the cluster's profile;
  *   1. if it is read-only, refuse with `KUI-READ-ONLY` **without calling the worker**, and record the
  *      refusal — an attempt to change a read-only cluster is exactly what an audit trail exists to notice;
  *   1. run the operation;
  *   1. record the outcome — always, including on failure and on cancellation.
  *
  * There is no step 5. The consumer service's guard invalidates a snapshot at the end; this service holds no
  * snapshot at all, because every fact it reports is read from a worker at the moment it is asked.
  *
  * ==On refusing a pause on a read-only cluster==
  *
  * Pausing a connector writes nothing to Kafka, so this refusal is stricter than the operation strictly
  * needs. It is the answer `Action.ConnectOperate` already encodes — `isAlter = true` decides the audit
  * question and the read-only question with one field — and a read-only cluster whose sinks can still be
  * stopped by anyone with a browser is not read-only in any sense an operator means. ADR-054 §3 argues it;
  * `RbacLawsSuite` asserts the vocabulary half and this guard is the half that runs.
  */
trait MutationGuard[F[_]] {

  def guard[A](
      principal: Principal,
      cluster: ClusterId,
      connect: ConnectName,
      connector: ConnectorName,
      operation: ConnectorOperation
  )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]]

  /** Guarded mutation variant that hands the already-resolved writable profile to `op` so callers do not
    * resolve `profileOf(cluster)` a second time.
    *
    * Defaults to resolving via `fallback` inside [[guard]] for source/binary compatibility with custom
    * `MutationGuard` implementations; [[MutationGuard.make]] overrides this to reuse its resolved profile.
    */
  private[application] def guardWithProfile[A](
      principal: Principal,
      cluster: ClusterId,
      connect: ConnectName,
      connector: ConnectorName,
      operation: ConnectorOperation
  )(op: ConnectProfileView => F[Either[KuiError, A]])(
      fallback: => F[Either[KuiError, ConnectProfileView]]
  )(using Monad[F]): F[Either[KuiError, A]] =
    guard(principal, cluster, connect, connector, operation)(
      fallback.flatMap {
        case Left(error) => error.asLeft[A].pure[F]
        case Right(profile) => op(profile)
      }
    )

  /** Atomically-resolved variant of [[guardWithProfile]] that hands both the writable [[ConnectProfileView]]
    * and its worker lookup from a single [[ClusterConnectSource.resolve]] call to `op` so concurrent cluster
    * removal cannot split profile lookup from worker resolution.
    *
    * Defaults to resolving via `fallback` inside [[guard]] for source/binary compatibility with custom
    * `MutationGuard` implementations; [[MutationGuard.make]] overrides this to reuse its atomic resolution.
    */
  private[application] def guardWithResolved[A](
      principal: Principal,
      cluster: ClusterId,
      connect: ConnectName,
      connector: ConnectorName,
      operation: ConnectorOperation
  )(
      op: (ConnectProfileView, ConnectName => F[Option[ConnectWorkerPort[F]]]) => F[Either[KuiError, A]]
  )(
      fallback: => F[
        Either[KuiError, (ConnectProfileView, ConnectName => F[Option[ConnectWorkerPort[F]]])]
      ]
  )(using Monad[F]): F[Either[KuiError, A]] =
    guard(principal, cluster, connect, connector, operation)(
      fallback.flatMap {
        case Left(error) => error.asLeft[A].pure[F]
        case Right((profile, workerOf)) => op(profile, workerOf)
      }
    )
}

object MutationGuard {

  private def safeLog[F[_]: Temporal](effect: => F[Unit]): F[Unit] =
    Temporal[F].unit.flatMap { _ =>
      val fa =
        try effect
        catch {
          case NonFatal(_) => Temporal[F].unit
        }
      fa.handleError(_ => ())
    }

  def make[F[_]: Temporal](
      profiles: ClusterConnectSource[F],
      audit: ConnectorOperationSink[F],
      logger: StructuredLogger[F]
  ): MutationGuard[F] =
    new MutationGuard[F] {

      def guard[A](
          principal: Principal,
          cluster: ClusterId,
          connect: ConnectName,
          connector: ConnectorName,
          operation: ConnectorOperation
      )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]] =
        execute(principal, cluster, connect, connector, operation, profiles.profileOf(cluster), identity)(_ =>
          op
        )

      override private[application] def guardWithProfile[A](
          principal: Principal,
          cluster: ClusterId,
          connect: ConnectName,
          connector: ConnectorName,
          operation: ConnectorOperation
      )(op: ConnectProfileView => F[Either[KuiError, A]])(
          @unused fallback: => F[Either[KuiError, ConnectProfileView]]
      )(using Monad[F]): F[Either[KuiError, A]] =
        execute(principal, cluster, connect, connector, operation, profiles.profileOf(cluster), identity)(op)

      override private[application] def guardWithResolved[A](
          principal: Principal,
          cluster: ClusterId,
          connect: ConnectName,
          connector: ConnectorName,
          operation: ConnectorOperation
      )(
          op: (ConnectProfileView, ConnectName => F[Option[ConnectWorkerPort[F]]]) => F[Either[KuiError, A]]
      )(
          @unused fallback: => F[
            Either[KuiError, (ConnectProfileView, ConnectName => F[Option[ConnectWorkerPort[F]]])]
          ]
      )(using Monad[F]): F[Either[KuiError, A]] =
        execute(principal, cluster, connect, connector, operation, profiles.resolve(cluster), _._1) {
          case (profile, workerOf) => op(profile, workerOf)
        }

      private def execute[R, A](
          principal: Principal,
          cluster: ClusterId,
          connect: ConnectName,
          connector: ConnectorName,
          operation: ConnectorOperation,
          lookup: F[Either[KuiError, R]],
          profileOf: R => ConnectProfileView
      )(op: R => F[Either[KuiError, A]]): F[Either[KuiError, A]] = {
        val resource = ConnectorOperationRecord.resourceOf(connect, connector)

        val context = Map(
          "service.name" -> ConnectService.Id.value,
          "cluster.id" -> cluster.value,
          "operation" -> operation.operation,
          "resource" -> LogSanitizer.sanitize(resource)
        )

        // Uncancelable as a whole, so a decided refusal or outcome is recorded exactly once whatever
        // happens to the request fiber while the sink is writing. The clock read sits inside the error
        // guard and the fallback log line is guarded itself: neither may replace the mutation's result.
        def write(outcome: MutationOutcome, reason: Option[String]): F[Unit] =
          Temporal[F].uncancelable { _ =>
            Temporal[F].realTimeInstant
              .flatMap { at =>
                audit.record(
                  ConnectorOperationRecord(
                    at = at,
                    principal = principal,
                    cluster = cluster,
                    connect = connect,
                    connector = connector,
                    operation = operation,
                    outcome = outcome,
                    detail = reason.map("reason" -> _).toMap
                  )
                )
              }
              // The sink never fails the operation it is recording, for `LoggingAuditSink`'s reason.
              .handleErrorWith(failure =>
                safeLog(
                  logger.error(context)(
                    s"the audit record could not be written (${MutationAuditPolicy.describeThrowable(failure)})"
                  )
                )
              )
          }

        lookup.flatMap {
          case Left(error) =>
            write(MutationOutcome.Failed, Some(s"${error.code.wire}: ${error.message}")).as(error.asLeft[A])

          case Right(resolved) if profileOf(resolved).readOnly =>
            val profile = profileOf(resolved)
            val refusal = MutationAuditPolicy.readOnlyRefusal(profile.displayName, operation.operation)

            safeLog(logger.info(context)("refused: the cluster is read-only")) >>
              write(MutationOutcome.Refused, Some(s"${refusal.code.wire}: ${refusal.message}"))
                .as(refusal.asLeft[A])

          case Right(resolved) =>
            Temporal[F].uncancelable { poll =>
              // Only `poll(op)` is cancelable; once the worker may have accepted the request, the audit
              // write runs uncancelably and exactly once per outcome. `op(resolved)` is built inside the
              // effect, so an `op` that throws while being built is audited as `Failed` like any other.
              poll(Temporal[F].unit.flatMap(_ => op(resolved)))
                .onCancel(
                  write(
                    MutationOutcome.Unknown,
                    Some("the operation was cancelled after the Connect cluster was asked to apply it")
                  )
                )
                .attempt
                .flatMap {
                  case Left(failure) =>
                    write(
                      MutationOutcome.Failed,
                      Some(s"${ErrorCode.Internal.wire}: ${MutationAuditPolicy.describeThrowable(failure)}")
                    ) >> Temporal[F].raiseError[Either[KuiError, A]](failure)
                  case Right(Right(value)) =>
                    write(MutationOutcome.Succeeded, None).as(value.asRight[KuiError])
                  case Right(Left(error)) =>
                    val outcome = MutationAuditPolicy.outcomeFor(error)

                    write(outcome, Some(s"${error.code.wire}: ${error.message}")).as(error.asLeft[A])
                }
            }
        }
      }
    }
}
