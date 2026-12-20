package kui.schema.application

import cats.effect.kernel.Temporal
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.ClusterId
import kui.kernel.error.{ErrorCode, KuiError}
import kui.schema.domain.SchemaRegistryPort
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationKind, MutationOutcome, MutationRecord}

/** Cohesive mutation guard for the schema service (ADR-047).
  *
  * Enforces the single refusal, dispatch, cancellation, and audit boundary shared by schema registration and
  * compatibility updates:
  *
  *   1. Resolve the cluster profile (`404 KUI-CLUSTER-NOT-FOUND`, audited via [[MutationAuditPolicy]]);
  *   1. Refuse read-only clusters (`405 KUI-READ-ONLY`) before touching any registry port;
  *   1. Run optional pre-dispatch validation (e.g. schema size/emptiness);
  *   1. Resolve the registry port (`501 KUI-UNSUPPORTED` when unconfigured);
  *   1. Dispatch inside `Temporal#uncancelable`: only the registry port call itself is cancelable via `poll`,
  *      so `MutationOutcome.Unknown` is recorded exclusively for post-dispatch cancellation and never for
  *      pre-dispatch cancellation, and the resulting audit record is written uncancelably with fallback
  *      logging.
  */
private[application] trait SchemaMutationGuard[F[_]] {

  def guard[A](
      principal: Principal,
      cluster: ClusterId,
      kind: MutationKind,
      resource: String,
      defaultAfter: Option[String],
      afterOnSuccess: A => Option[String],
      errorReason: SchemaMutationGuard.ErrorReasonFormat,
      cancelReason: String,
      validate: => Option[KuiError] = None,
      onOutcome: Option[Either[KuiError, A] => F[Unit]] = None
  )(
      run: SchemaRegistryPort[F] => F[SchemaMutationGuard.Dispatched[A]]
  ): F[Either[KuiError, A]]
}

private[application] object SchemaMutationGuard {

  /** Controls how a typed [[KuiError]] is summarized into the audit record's `reason` detail. */
  enum ErrorReasonFormat {

    /** Records only `error.code.wire` so registry error messages that may quote schema content never enter
      * the audit log.
      */
    case CodeOnly

    /** Records `s"${error.code.wire}: ${error.message}"`. */
    case CodeAndMessage

    def render(error: KuiError): String = this match {
      case CodeOnly => error.code.wire
      case CodeAndMessage => s"${error.code.wire}: ${error.message}"
    }
  }

  /** The outcome of a dispatched registry port call together with any `before` state captured for audit. */
  final case class Dispatched[A](before: Option[String], result: Either[KuiError, A])

  def make[F[_]: Temporal](
      registries: ClusterRegistries[F],
      audit: AuditSink[F],
      logger: StructuredLogger[F]
  ): SchemaMutationGuard[F] =
    new SchemaMutationGuard[F] {

      def guard[A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          defaultAfter: Option[String],
          afterOnSuccess: A => Option[String],
          errorReason: ErrorReasonFormat,
          cancelReason: String,
          validate: => Option[KuiError] = None,
          onOutcome: Option[Either[KuiError, A] => F[Unit]] = None
      )(
          run: SchemaRegistryPort[F] => F[Dispatched[A]]
      ): F[Either[KuiError, A]] = {
        val context = Map(
          "service.name" -> SchemaService.Id.value,
          "cluster.id" -> cluster.value,
          "operation" -> kind.operation,
          "resource" -> SchemaLogSanitizer.sanitize(resource),
          "principal" -> SchemaLogSanitizer.sanitize(principal.name.value)
        )

        def write(
            outcome: MutationOutcome,
            before: Option[String],
            after: Option[String],
            reason: Option[String]
        ): F[Unit] =
          // Uncancelable as a whole, so a decided refusal or outcome is recorded exactly once whatever
          // happens to the request fiber while the sink is writing. The clock read sits inside the error
          // guard and the fallback log line is guarded itself: neither may replace the mutation's result.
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
                    before = before,
                    after = after,
                    outcome = outcome,
                    detail = reason.map("reason" -> _).toMap
                  )
                )
              }
              .handleErrorWith(failure =>
                logger
                  .error(context)(
                    s"the audit record could not be written (${MutationAuditPolicy.describeThrowable(failure)})"
                  )
                  .handleError(_ => ())
              )
          }

        def refuse(error: KuiError): F[Either[KuiError, A]] =
          write(
            MutationAuditPolicy.outcomeFor(error),
            None,
            defaultAfter,
            Some(errorReason.render(error))
          ).as(error.asLeft[A])

        registries.profile(cluster).flatMap {
          case None =>
            refuse(RegistryAccess.unknownCluster(cluster))

          case Some(profile) if profile.readOnly =>
            val refusal = MutationAuditPolicy.readOnlyRefusal(profile.displayName, kind.operation)
            logger.info(context)("refused: the cluster is read-only").handleError(_ => ()) >>
              refuse(refusal)

          case Some(_) =>
            validate match {
              case Some(invalid) => refuse(invalid)
              case None =>
                registries.registry(cluster).flatMap {
                  case None =>
                    refuse(RegistryAccess.notConfigured(cluster))

                  case Some(port) =>
                    Temporal[F].uncancelable { poll =>
                      // Only `poll(run(port))` is cancelable. A cancelled write is recorded as `Unknown`: an
                      // HTTP request that was cut off may still have been applied, and a record claiming
                      // either way would be a lie. Once the registry has answered, operational logging and
                      // the outcome's single audit write run uncancelably, so cancellation can neither drop
                      // the record nor add a second `Unknown` record.
                      poll(Temporal[F].unit.flatMap(_ => run(port)))
                        .onCancel(write(MutationOutcome.Unknown, None, defaultAfter, Some(cancelReason)))
                        .attempt
                        .flatMap {
                          case Left(failure) =>
                            write(
                              MutationOutcome.Failed,
                              None,
                              defaultAfter,
                              Some(
                                s"${ErrorCode.Internal.wire}: ${MutationAuditPolicy.describeThrowable(failure)}"
                              )
                            ) >> Temporal[F].raiseError[Either[KuiError, A]](failure)
                          case Right(dispatched) =>
                            onOutcome.traverse_(fn => fn(dispatched.result).handleError(_ => ())) >>
                              (dispatched.result match {
                                case Right(value) =>
                                  write(
                                    MutationOutcome.Succeeded,
                                    dispatched.before,
                                    afterOnSuccess(value),
                                    None
                                  ).as(value.asRight[KuiError])
                                case Left(error) =>
                                  write(
                                    MutationAuditPolicy.outcomeFor(error),
                                    dispatched.before,
                                    defaultAfter,
                                    Some(errorReason.render(error))
                                  ).as(error.asLeft[A])
                              })
                        }
                    }
                }
            }
        }
      }
    }
}
