package kui.message.application.produce

import scala.util.Try

import cats.Monad
import cats.effect.kernel.{MonadCancel, Ref, Resource, Temporal}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.ClusterId
import kui.kernel.error.KuiError
import kui.message.domain.ports.ClusterProfileSource
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationKind, MutationOutcome, MutationRecord}

/** The only way this service changes a cluster (ADR-047).
  *
  * KUI's first mutations ship before global read-only mode, RBAC and the audit topic exist. ADR-047 says they
  * may not ship *bare*, and names the three things that have to arrive with them. All three are here:
  *
  *   1. the per-cluster `readOnly` refusal — `KUI-READ-ONLY`, decided **before any Kafka client is touched**,
  *      which on this path means before a producer is opened, before a serde runs and before a byte is read;
  *   2. the audit record — exactly one per attempt, successful or not, through `AuditSink[F]`;
  *   3. the `MutationKind` marker, which is a parameter of [[guard]] rather than a convention, so a mutation
  *      added without a classification does not compile.
  *
  * The consumer service has the same guard over the same port, and the two are deliberately separate objects
  * rather than one shared one: rule A11 forbids either service seeing the other's application layer, and the
  * thing that must not drift — the record, the outcome vocabulary and the port — is declared once in
  * `libs/security-core`, which is where both of them read it from. So are the three rules this guard applies
  * to them: the read-only refusal's wording, which outcome a typed error is recorded as, and how a throwable
  * is named without its message. All three are `MutationAuditPolicy`'s, never a copy here.
  *
  * ==Why the audit sink can never fail a mutation==
  *
  * Because an operator's cluster matters more than KUI's bookkeeping. A sink that could refuse would one day
  * refuse a produce because a log disk was full. Every failure inside it is caught, logged, and dropped.
  */
trait MutationGuard[F[_]] {

  /** Wraps one mutation. The order is fixed and tested:
    *
    *   1. resolve the cluster's profile — a cluster this deployment does not have is `KUI-CLUSTER-NOT-FOUND`
    *      and is recorded, because an attempt to write to a cluster that is not there is worth having
    *      noticed;
    *   2. if the profile says read-only, refuse and record the refusal, without running `op` at all;
    *   3. run `op`;
    *   4. record the outcome — always, including on failure and on cancellation.
    *
    * @param principal
    *   who is doing this, as the gateway signed it and this service verified it. It is a parameter of the
    *   call rather than of [[MutationGuard.make]] because it is a property of the request in flight, and a
    *   guard built once at start-up cannot know it. Until authentication exists every request arrives as
    *   `Principal.Anonymous`, which is an honest record of a deployment with no login.
    * @param resource
    *   what was operated on, in the shape an operator recognises: `orders.v1`, `orders.v1:3`.
    * @param detail
    *   short strings worth recording. **Never a payload and never a credential**: an audit log is routinely
    *   more widely readable than the data it describes, which is exactly why it must not contain the data.
    */
  def guard[A](
      principal: Principal,
      cluster: ClusterId,
      kind: MutationKind,
      resource: String,
      detail: Map[String, String] = Map.empty
  )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]]

  /** Wraps a mutation separated into a read-only `prepare` phase and a side-effecting `dispatch` phase.
    *
    * Preparation runs cancelably without `onCancel(MutationOutcome.Unknown)` because nothing has been sent to
    * the broker yet — cancelling a pre-dispatch metadata lookup, Schema Registry serialization, or source
    * scan must not fabricate an `Unknown` audit record. Decided `Left` refusals and raised exceptions from
    * preparation are still audited uncancelably. Only `dispatch` runs inside
    * `onCancel(MutationOutcome.Unknown)`.
    *
    * Defaults to delegating through [[guard]] for source and binary compatibility with custom
    * implementations; [[MutationGuard.make]] overrides this to scope `onCancel(MutationOutcome.Unknown)`
    * strictly to `dispatch`.
    */
  def guardPrepared[P, A](
      principal: Principal,
      cluster: ClusterId,
      kind: MutationKind,
      resource: String,
      detail: Map[String, String] = Map.empty
  )(prepare: F[Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(using
      Monad[F]
  ): F[Either[KuiError, A]] =
    guard(principal, cluster, kind, resource, detail)(prepare.flatMap(_.flatTraverse(dispatch)))

  /** Like [[guardPrepared]], when preparation acquires a `Resource` (such as a `KafkaProducer`) that must be
    * held across validation/serialization and into `dispatch`, and released on every exit path without
    * triggering `MutationOutcome.Unknown` if cancelled before `dispatch`.
    *
    * Defaults to delegating through [[guard]] for source and binary compatibility with custom
    * implementations; [[MutationGuard.make]] overrides this to scope `onCancel(MutationOutcome.Unknown)`
    * strictly to `dispatch`.
    */
  def guardPreparedResource[P, A](
      principal: Principal,
      cluster: ClusterId,
      kind: MutationKind,
      resource: String,
      detail: Map[String, String] = Map.empty
  )(prepare: Resource[F, Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(using
      MonadCancel[F, Throwable]
  ): F[Either[KuiError, A]] =
    guard(principal, cluster, kind, resource, detail)(prepare.use(_.flatTraverse(dispatch)))
}

object MutationGuard {

  /** The log context every line this guard writes carries, so an operator can grep one operation out of a
    * busy service.
    */
  val ServiceName: String = "kui-message"

  def make[F[_]: Temporal](
      profiles: ClusterProfileSource[F],
      audit: AuditSink[F],
      logger: StructuredLogger[F]
  ): MutationGuard[F] =
    new MutationGuard[F] {

      private def safeLog(action: => F[Unit]): F[Unit] =
        Temporal[F].unit.flatMap { _ =>
          Try(action).fold(_ => Temporal[F].unit, _.handleError(_ => ()))
        }

      def guard[A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          detail: Map[String, String]
      )(op: F[Either[KuiError, A]]): F[Either[KuiError, A]] =
        guardPreparedResource[Unit, A](principal, cluster, kind, resource, detail)(
          Resource.pure[F, Either[KuiError, Unit]](().asRight[KuiError])
        )(_ => op)

      override def guardPrepared[P, A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          detail: Map[String, String]
      )(prepare: F[Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(using
          Monad[F]
      ): F[Either[KuiError, A]] =
        guardPreparedResource[P, A](principal, cluster, kind, resource, detail)(
          Resource.eval(Temporal[F].unit.flatMap(_ => prepare))
        )(dispatch)

      override def guardPreparedResource[P, A](
          principal: Principal,
          cluster: ClusterId,
          kind: MutationKind,
          resource: String,
          detail: Map[String, String]
      )(prepare: Resource[F, Either[KuiError, P]])(dispatch: P => F[Either[KuiError, A]])(using
          MonadCancel[F, Throwable]
      ): F[Either[KuiError, A]] = {
        val context = Map(
          "service.name" -> ServiceName,
          "cluster.id" -> cluster.value,
          "operation" -> kind.operation,
          "resource" -> resource
        )

        // Uncancelable as a whole, so a decided refusal or outcome is recorded exactly once whatever
        // happens to the request fiber while the sink is writing. The clock read sits inside the error
        // guard and the fallback log line is guarded itself: neither may replace the mutation's result.
        def write(outcome: MutationOutcome, extra: Map[String, String]): F[Unit] =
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
                    // A produce has no "before": there was no record there to overwrite. Saying `None`
                    // is the honest answer, and it is different from saying the before value was empty.
                    before = None,
                    after = None,
                    outcome = outcome,
                    detail = detail ++ extra
                  )
                )
              }
              .handleErrorWith(failure =>
                safeLog(
                  logger.error(context)(
                    s"the audit record could not be written (${MutationGuard.describeFailure(failure)})"
                  )
                )
              )
          }

        def auditResult(result: Either[Throwable, Either[KuiError, A]]): F[Either[KuiError, A]] =
          result match {
            case Left(failure) =>
              write(MutationOutcome.Failed, Map("reason" -> MutationGuard.describeFailure(failure))) >>
                Temporal[F].raiseError[Either[KuiError, A]](failure)

            case Right(Right(value)) =>
              // No log line of its own here. The audit sink writes exactly one, with the same
              // sentence and the structured fields an operator greps on; a second one from the
              // guard put every successful produce in the log twice, which was visible the first
              // time this ran against a real broker.
              write(MutationOutcome.Succeeded, Map.empty).as(value.asRight[KuiError])

            case Right(Left(error)) =>
              // `KUI-TIMEOUT` is `Unknown`, like a cancellation: the request reached the broker and
              // nothing says it was not applied. Any other 4xx is `Refused`, any other 5xx `Failed`.
              write(
                MutationAuditPolicy.outcomeFor(error),
                Map("reason" -> s"${error.code.wire}: ${error.message}")
              ).as(error.asLeft[A])
          }

        profiles.cluster(cluster).flatMap {
          case Left(error) =>
            write(MutationOutcome.Failed, Map("reason" -> s"${error.code.wire}: ${error.message}"))
              .as(error.asLeft[A])

          case Right(profile) if profile.readOnly =>
            val refusal = MutationAuditPolicy.readOnlyRefusal(profile.name, kind.operation)

            // One step, as the outcome arms are: a cancellation between the log line and the record
            // cannot leave a refusal unrecorded, and a failing logger is best-effort here as it is in
            // `write`. Unguarded, it short-circuited the record and turned `KUI-READ-ONLY` into a 500.
            Temporal[F]
              .uncancelable { _ =>
                safeLog(logger.info(context)("refused: the cluster is read-only")) >>
                  write(MutationOutcome.Refused, Map("reason" -> refusal.message))
              }
              .as(refusal.asLeft[A])

          case Right(_) =>
            Ref.of[F, Boolean](false).flatMap { audited =>
              def auditOnce(result: Either[Throwable, Either[KuiError, A]]): F[Either[KuiError, A]] =
                Temporal[F].uncancelable { _ =>
                  audited.getAndSet(true).flatMap {
                    case true =>
                      result match {
                        case Left(failure) => Temporal[F].raiseError[Either[KuiError, A]](failure)
                        case Right(value) => value.pure[F]
                      }
                    case false => auditResult(result)
                  }
                }

              // Preparation runs cancelably WITHOUT `onCancel(MutationOutcome.Unknown)` so cancelling
              // pre-dispatch reads, serialization, or scans does not fabricate an `Unknown` audit record.
              // Decided `Left` refusals and raised exceptions from preparation are still audited
              // uncancelably. Only `dispatch` runs inside `onCancel(MutationOutcome.Unknown)`.
              prepare
                .use {
                  case Left(error) =>
                    auditOnce(Right(Left(error)))

                  case Right(prepared) =>
                    Temporal[F].uncancelable { poll =>
                      // Check cancellation once before arming `onCancel(MutationOutcome.Unknown)` so a
                      // cancellation that arrived right after `prepare` completed does not claim a
                      // request was sent.
                      poll(Temporal[F].unit) >>
                        poll(Temporal[F].unit.flatMap(_ => dispatch(prepared)))
                          .onCancel(
                            Temporal[F].uncancelable { _ =>
                              audited.getAndSet(true).flatMap {
                                case true => Temporal[F].unit
                                case false =>
                                  write(
                                    MutationOutcome.Unknown,
                                    Map("reason" -> "the operation was cancelled after the request was sent")
                                  )
                              }
                            }
                          )
                          .attempt
                          .flatMap(auditOnce)
                    }
                }
                .handleErrorWith(failure => auditOnce(Left(failure)))
            }
        }
      }
    }

  /** Sanitized label for an uncaught throwable, derived from its class name and never its message.
    *
    * Kafka and infrastructure exceptions routinely carry bootstrap strings, SASL principals, or rejected
    * configuration secrets in `getMessage`; writing raw exception messages into the audit trail or error logs
    * violates ADR-023 and this guard's own contract. The rule is `MutationAuditPolicy.describeThrowable`'s;
    * this is the name the guard's call sites read it by.
    */
  private[produce] def describeFailure(failure: Throwable): String =
    MutationAuditPolicy.describeThrowable(failure)
}
