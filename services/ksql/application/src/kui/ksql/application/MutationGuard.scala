package kui.ksql.application

import scala.annotation.unused

import cats.Monad
import cats.effect.kernel.Temporal
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.ksql.domain.KsqlStatement
import kui.security.Principal
import kui.security.audit.{MutationAuditPolicy, MutationOutcome}

/** The only way a statement runs in this service (ADR-047).
  *
  * ==A cancelled statement is `Unknown`, and this is the fifth service to say so==
  *
  * Five services implement this classification and they used to disagree about one case. `AuditSink`'s own
  * words for why a cancellation is `MutationOutcome.Unknown` — "Kafka gives no guarantee that it was not
  * applied, so a record claiming either would be a lie" — were written about a Kafka write, and they survive
  * the move to a ksqlDB statement **more** strongly than they did to a Connect worker: a ksqlDB statement is
  * written to the command topic before the HTTP response is composed, so a cancellation that lands between
  * the request going out and the answer coming back has very often already created the stream. A record
  * saying `Failed` would tell an incident review that a topic was never dropped when it may well have been.
  * The topic and message services wrote `Failed` here and W6-A1 repaired both; this is not a third.
  *
  * ==The order, and it is asserted rather than described==
  *
  *   1. resolve the cluster's profile;
  *   1. if it is read-only, refuse with `KUI-READ-ONLY` **without calling the server**, and record the
  *      refusal — an attempt to change a read-only cluster is exactly what an audit trail exists to notice;
  *   1. run the operation, which is where the plan token is checked and where the server is called;
  *   1. record the outcome — always, including on failure, on refusal and on cancellation.
  *
  * There is no step 5. The consumer service's guard invalidates a snapshot at the end; this service holds no
  * snapshot at all, because every fact it reports is read from a server at the moment it is asked.
  *
  * ==On the read-only refusal being the second one==
  *
  * `RbacGuard.fromPolicy` applies the read-only gate at the route, before this runs, and applies it whether
  * or not RBAC is enabled — so in the wired product this branch is the second refusal and not the first. It
  * is here anyway and it is **reachable**, which is the difference between depth and decoration: a
  * composition root built with `RbacGuard.allowAll` — which `SecuredRoutes`' single-argument constructor
  * still offers — has no first refusal at all, and this guard is then the only thing between a read-only
  * cluster and a `DROP`. `MutationGuardSuite` drives it directly and `KsqlRoutesSuite` drives the wired pair,
  * so both statements are held by cases rather than by this paragraph.
  */
trait MutationGuard[F[_]] {

  def guard[A](
      principal: Principal,
      cluster: ClusterId,
      statement: KsqlStatement,
      operation: String,
      outcomeOf: A => MutationOutcome = (_: A) => MutationOutcome.Succeeded
  )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]]

  /** Two-phase guarded mutation separating pre-dispatch preparation (configuration checks, confirmation token
    * verification, client lookup) from the post-dispatch ksqlDB execution.
    *
    * `prepare` runs before the post-dispatch `onCancel(MutationOutcome.Unknown)` scope so cancelling a
    * pre-dispatch read such as `client.objects` never writes a false `Unknown` audit record claiming ksqlDB
    * may have executed the statement. Decided `Left` refusals and unexpected exceptions from `prepare` are
    * still audited via [[MutationAuditPolicy.outcomeFor]] / `MutationOutcome.Failed`. Only
    * `dispatch(prepared)` runs inside the post-dispatch `Unknown` cancellation scope.
    *
    * Defaults to [[guard]] for source and binary compatibility with custom implementations.
    */
  def guardPrepared[P, A](
      principal: Principal,
      cluster: ClusterId,
      statement: KsqlStatement,
      operation: String,
      outcomeOf: A => MutationOutcome = (_: A) => MutationOutcome.Succeeded
  )(prepare: F[Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(using
      Monad[F]
  ): F[Either[KuiError, A]] =
    guard(principal, cluster, statement, operation, outcomeOf)(
      prepare.flatMap {
        case Left(error) => error.asLeft[A].pure[F]
        case Right(prepared) => dispatch(prepared)
      }
    )

  /** Profile-reusing variant of [[guardPrepared]] that hands the guard's already-resolved writable
    * [[KsqlProfileView]] to `prepare` so callers do not look up `profileOf(cluster)` a second time.
    */
  private[application] def guardPreparedWithProfile[P, A](
      principal: Principal,
      cluster: ClusterId,
      statement: KsqlStatement,
      operation: String,
      outcomeOf: A => MutationOutcome = (_: A) => MutationOutcome.Succeeded
  )(prepare: KsqlProfileView => F[Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(
      fallback: => F[Either[KuiError, KsqlProfileView]]
  )(using Monad[F]): F[Either[KuiError, A]] =
    guardPrepared(principal, cluster, statement, operation, outcomeOf)(
      fallback.flatMap {
        case Left(error) => error.asLeft[P].pure[F]
        case Right(profile) => prepare(profile)
      }
    )(dispatch)

  /** Atomically-resolved variant of [[guardPrepared]] that hands both the writable [[KsqlProfileView]] and
    * its [[KsqlClient]] from a single [[ClusterKsqlSource.resolve]] call to `prepare`.
    */
  private[application] def guardPreparedWithResolved[P, A](
      principal: Principal,
      cluster: ClusterId,
      statement: KsqlStatement,
      operation: String,
      outcomeOf: A => MutationOutcome = (_: A) => MutationOutcome.Succeeded
  )(prepare: (KsqlProfileView, Option[KsqlClient[F]]) => F[Either[KuiError, P]])(
      dispatch: P => F[Either[KuiError, A]]
  )(
      fallback: => F[Either[KuiError, (KsqlProfileView, Option[KsqlClient[F]])]]
  )(using Monad[F]): F[Either[KuiError, A]] =
    guardPrepared(principal, cluster, statement, operation, outcomeOf)(
      fallback.flatMap {
        case Left(error) => error.asLeft[P].pure[F]
        case Right((profile, client)) => prepare(profile, client)
      }
    )(dispatch)
}

object MutationGuard {

  def make[F[_]: Temporal](
      profiles: ClusterKsqlSource[F],
      audit: KsqlStatementSink[F],
      logger: StructuredLogger[F]
  ): MutationGuard[F] =
    new MutationGuard[F] {

      def guard[A](
          principal: Principal,
          cluster: ClusterId,
          statement: KsqlStatement,
          operation: String,
          outcomeOf: A => MutationOutcome
      )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]] =
        runPrepared(
          principal,
          cluster,
          statement,
          operation,
          outcomeOf,
          profiles.profileOf(cluster),
          identity
        )(_ => Temporal[F].pure(().asRight[KuiError]))(_ => op)

      override def guardPrepared[P, A](
          principal: Principal,
          cluster: ClusterId,
          statement: KsqlStatement,
          operation: String,
          outcomeOf: A => MutationOutcome
      )(prepare: F[Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(using
          @unused monad: Monad[F]
      ): F[Either[KuiError, A]] =
        runPrepared(
          principal,
          cluster,
          statement,
          operation,
          outcomeOf,
          profiles.profileOf(cluster),
          identity
        )(_ => prepare)(dispatch)

      override private[application] def guardPreparedWithProfile[P, A](
          principal: Principal,
          cluster: ClusterId,
          statement: KsqlStatement,
          operation: String,
          outcomeOf: A => MutationOutcome
      )(prepare: KsqlProfileView => F[Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(
          @unused fallback: => F[Either[KuiError, KsqlProfileView]]
      )(using @unused monad: Monad[F]): F[Either[KuiError, A]] =
        runPrepared(
          principal,
          cluster,
          statement,
          operation,
          outcomeOf,
          profiles.profileOf(cluster),
          identity
        )(prepare)(dispatch)

      override private[application] def guardPreparedWithResolved[P, A](
          principal: Principal,
          cluster: ClusterId,
          statement: KsqlStatement,
          operation: String,
          outcomeOf: A => MutationOutcome
      )(prepare: (KsqlProfileView, Option[KsqlClient[F]]) => F[Either[KuiError, P]])(
          dispatch: P => F[Either[KuiError, A]]
      )(
          @unused fallback: => F[Either[KuiError, (KsqlProfileView, Option[KsqlClient[F]])]]
      )(using @unused monad: Monad[F]): F[Either[KuiError, A]] =
        runPrepared(
          principal,
          cluster,
          statement,
          operation,
          outcomeOf,
          profiles.resolve(cluster),
          _._1
        ) { case (profile, client) => prepare(profile, client) }(dispatch)

      private def runPrepared[R, P, A](
          principal: Principal,
          cluster: ClusterId,
          statement: KsqlStatement,
          operation: String,
          outcomeOf: A => MutationOutcome,
          lookup: F[Either[KuiError, R]],
          profileOf: R => KsqlProfileView
      )(prepare: R => F[Either[KuiError, P]])(
          dispatch: P => F[Either[KuiError, A]]
      ): F[Either[KuiError, A]] = {
        val resource = KsqlStatementRecord.resourceOf(cluster)

        val context = Map(
          "service.name" -> KsqlService.Id.value,
          "cluster.id" -> cluster.value,
          "operation" -> operation,
          "resource" -> resource
        )

        // Uncancelable as a whole, so a decided refusal or outcome is recorded exactly once whatever
        // happens to the request fiber while the sink is writing. The clock read sits inside the error
        // guard and the fallback log line is guarded itself: neither may replace the mutation's result.
        def write(outcome: MutationOutcome, reason: Option[String]): F[Unit] =
          Temporal[F].uncancelable { _ =>
            Temporal[F].realTimeInstant
              .flatMap { at =>
                audit.record(
                  KsqlStatementRecord(
                    at = at,
                    principal = principal,
                    cluster = cluster,
                    statement = statement.canonical,
                    shape = statement.shape,
                    destructive = statement.destructive,
                    operation = operation,
                    outcome = outcome,
                    detail = reason.map("reason" -> _).toMap
                  )
                )
              }
              // The sink never fails the operation it is recording, for `LoggingAuditSink`'s reason.
              .handleErrorWith(failure =>
                logger
                  .error(context)(
                    s"the audit record could not be written (${MutationAuditPolicy.describeThrowable(failure)})"
                  )
                  .handleError(_ => ())
              )
          }

        lookup.flatMap {
          case Left(error) =>
            write(MutationOutcome.Failed, Some(s"${error.code.wire}: ${error.message}")).as(error.asLeft[A])

          case Right(resolved) if profileOf(resolved).readOnly =>
            val profile = profileOf(resolved)
            val refusal = ApplicationError.Refused(
              ErrorCode.ReadOnly,
              s"cluster ${profile.displayName} is configured read-only, so no ksqlDB statement is accepted"
            )

            logger.info(context)("refused: the cluster is read-only").handleError(_ => ()) >>
              write(MutationOutcome.Refused, Some(s"${refusal.code.wire}: ${refusal.message}"))
                .as(refusal.asLeft[A])

          case Right(resolved) =>
            Temporal[F].uncancelable { poll =>
              // Pre-dispatch checks run cancelably WITHOUT `onCancel(Unknown)` because ksqlDB has not been
              // asked to execute the statement yet. Any decided refusal or failure is still audited
              // uncancelably.
              poll(Temporal[F].unit.flatMap(_ => prepare(resolved))).attempt.flatMap {
                case Left(failure) =>
                  write(
                    MutationOutcome.Failed,
                    Some(s"${ErrorCode.Internal.wire}: ${MutationAuditPolicy.describeThrowable(failure)}")
                  ) >> Temporal[F].raiseError[Either[KuiError, A]](failure)

                case Right(Left(error)) =>
                  val outcome = MutationAuditPolicy.outcomeFor(error)
                  write(outcome, Some(s"${error.code.wire}: ${error.message}")).as(error.asLeft[A])

                case Right(Right(prepared)) =>
                  // Only `poll(dispatch(prepared))` is cancelable inside the post-dispatch scope; once the
                  // server may have run the statement, cancellation is audited as `Unknown` and any settled
                  // outcome is audited uncancelably and exactly once.
                  poll(Temporal[F].unit.flatMap(_ => dispatch(prepared)))
                    .onCancel(
                      write(
                        MutationOutcome.Unknown,
                        Some("the statement was cancelled after the ksqlDB cluster was asked to run it")
                      )
                    )
                    .attempt
                    .flatMap {
                      case Left(failure) =>
                        write(
                          MutationOutcome.Failed,
                          Some(
                            s"${ErrorCode.Internal.wire}: ${MutationAuditPolicy.describeThrowable(failure)}"
                          )
                        ) >> Temporal[F].raiseError[Either[KuiError, A]](failure)
                      case Right(Right(value)) =>
                        val outcome = outcomeOf(value)
                        val reason = Option.when(outcome == MutationOutcome.Unknown)(
                          "the command is accepted but completion is still pending"
                        )
                        write(outcome, reason).as(value.asRight[KuiError])
                      case Right(Left(error)) =>
                        val outcome = MutationAuditPolicy.outcomeFor(error)

                        write(outcome, Some(s"${error.code.wire}: ${error.message}")).as(error.asLeft[A])
                    }
              }
            }
        }
      }
    }
}
