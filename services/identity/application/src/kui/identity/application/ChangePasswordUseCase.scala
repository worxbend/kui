package kui.identity.application

import cats.effect.kernel.{Clock, Sync}
import cats.effect.syntax.all.*
import cats.syntax.all.*

import kui.identity.domain.*
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{Secret, UserName}
import kui.security.audit.{AuthAuditSink, AuthenticationEvent, AuthenticationRecord, MutationOutcome}
import kui.security.{Principal, PrincipalKind}

/** Setting a new password, and finishing the forced change a first sign-in requires (AU-002).
  *
  * ==Why it takes a challenge and not a username==
  *
  * The challenge comes from [[LoginUseCase]], which issued it only after verifying the current password. So
  * reaching this use case at all is proof that the caller knew the password a moment ago, and the endpoint
  * cannot be used to set somebody else's password by naming them. It is single-use and expires in minutes
  * ([[SingleUseTokens]]), so a challenge left in a browser's history is worthless.
  *
  * ==Why it does not check the old password again==
  *
  * Because the challenge *is* that check, and asking twice would mean the endpoint accepts a username and a
  * password — which is a second login endpoint with different rate limiting and different logging. One way
  * in, not two.
  */
final class ChangePasswordUseCase[F[_]: Sync](
    config: IdentityConfig,
    users: UserDirectory[F],
    hasher: PasswordHasher[F],
    challenges: SingleUseTokens[F, UserName],
    audit: AuthAuditSink[F]
) {

  def apply(challenge: Secret[String], newPassword: Secret[String]): F[Either[KuiError, Unit]] =
    if config.mode != AuthMode.Form then
      Sync[F]
        .pure(
          ApplicationError
            .Unsupported(s"changing a KUI password when kui.auth.type is '${config.mode.wire}'")
            .asLeft[Unit]
        )
    else
      PasswordRules.check(newPassword) match {
        case Left(broken) => Sync[F].pure(DomainError.fromValidation(broken).asLeft[Unit])
        case Right(accepted) => redeem(challenge, accepted)
      }

  private def redeem(challenge: Secret[String], newPassword: Secret[String]): F[Either[KuiError, Unit]] =
    Sync[F].uncancelable { poll =>
      for {
        now <- Clock[F].realTimeInstant
        claimed <- challenges.redeem(challenge, now)
        result <- claimed match {
          case None =>
            AuthAuditing
              .recordBestEffort(
                audit,
                AuthenticationRecord.refused(now, AuthenticationEvent.PasswordChange, "unknown")
              )
              .as(ChangePasswordUseCase.Refusal.asLeft[Unit])
          case Some(name) =>
            def writePrePersistAudit(principal: Principal, outcome: MutationOutcome): F[Unit] =
              AuthAuditing.recordBestEffort(
                audit,
                AuthenticationRecord(
                  now,
                  AuthenticationEvent.PasswordChange,
                  name.value,
                  principal,
                  outcome,
                  Map.empty
                )
              )

            poll(Sync[F].defer(users.find(name.value)))
              .onCancel(writePrePersistAudit(Principal.Anonymous, MutationOutcome.Failed))
              .attempt
              .flatMap {
                case Left(failure) =>
                  writePrePersistAudit(Principal.Anonymous, MutationOutcome.Failed) >>
                    Sync[F].raiseError[Either[KuiError, Unit]](failure)

                // The account was there a moment ago and is not now — a configuration reload between the
                // login and the change. Refused with the same sentence as an invalid challenge: the caller
                // can do nothing different either way, and the two are not worth distinguishing to them.
                case Right(None) =>
                  AuthAuditing
                    .recordBestEffort(
                      audit,
                      AuthenticationRecord.refused(now, AuthenticationEvent.PasswordChange, name.value)
                    )
                    .as(ChangePasswordUseCase.Refusal.asLeft[Unit])

                case Right(Some(account)) =>
                  val principal = Principal(account.name, Set.empty, PrincipalKind.Session)

                  def writeAudit(outcome: MutationOutcome): F[Unit] =
                    AuthAuditing.recordBestEffort(
                      audit,
                      AuthenticationRecord(
                        now,
                        AuthenticationEvent.PasswordChange,
                        account.name.value,
                        principal,
                        outcome,
                        Map.empty
                      )
                    )

                  poll(Sync[F].defer(hasher.hash(newPassword)))
                    .onCancel(writeAudit(MutationOutcome.Failed))
                    .attempt
                    .flatMap {
                      case Left(failure) =>
                        writeAudit(MutationOutcome.Failed) >>
                          Sync[F].raiseError[Either[KuiError, Unit]](failure)

                      case Right(hashed) =>
                        // Only `poll(Sync[F].defer(users.updateOutcome(...)))` is cancelable. Once the
                        // directory may have persisted the password — whether it returned Right(()),
                        // returned a typed failure, or raised — the audit write runs uncancelably and never
                        // replaces the mutation's own outcome. Cancellation in flight leaves persistence
                        // indeterminate, so we record Unknown.
                        poll(Sync[F].defer(users.updateOutcome(account.withPassword(hashed))))
                          .onCancel(writeAudit(MutationOutcome.Unknown))
                          .attempt
                          .flatMap {
                            case Left(failure) =>
                              writeAudit(MutationOutcome.Failed) >>
                                Sync[F].raiseError[Either[KuiError, Unit]](failure)

                            case Right(Left(failure)) =>
                              // The change could not be saved. The audit outcome and error code reflect why:
                              // deployment configuration vs concurrent conflict vs indeterminate timeout
                              // (ADR-047) vs transient store outage.
                              classifyFailure(failure) match {
                                case (outcome, error) =>
                                  writeAudit(outcome).as(error.asLeft[Unit])
                              }

                            case Right(Right(())) =>
                              writeAudit(MutationOutcome.Succeeded).as(().asRight[KuiError])
                          }
                    }
              }
        }
      } yield result
    }

  private def classifyFailure(failure: UpdateFailure): (MutationOutcome, KuiError) = failure match {
    case UpdateFailure.ReadOnly(message) =>
      MutationOutcome.Failed -> ApplicationError.Refused(ErrorCode.Unsupported, message)
    case UpdateFailure.NotConfigured(message) =>
      MutationOutcome.Failed -> ApplicationError.Refused(ErrorCode.StoreNotConfigured, message)
    case UpdateFailure.Conflict(message) =>
      MutationOutcome.Failed -> ApplicationError.Refused(ErrorCode.ConfigVersionConflict, message)
    case UpdateFailure.Timeout(message) =>
      MutationOutcome.Unknown -> InfrastructureError.Remote(ErrorCode.Timeout, message, Nil)
    case UpdateFailure.Unavailable(message) =>
      MutationOutcome.Failed -> InfrastructureError.Remote(ErrorCode.StoreUnavailable, message, Nil)
  }
}

object ChangePasswordUseCase {

  /** A challenge that was never issued, has already been used, or has expired. One sentence for all three,
    * because the caller's next step is the same in every case: sign in again.
    */
  val Refusal: KuiError =
    ApplicationError.Unauthenticated("that password change is no longer valid; sign in again")
}
