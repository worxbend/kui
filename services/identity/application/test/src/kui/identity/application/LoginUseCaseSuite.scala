package kui.identity.application

import scala.concurrent.duration.DurationInt

import cats.Functor
import cats.effect.kernel.Deferred
import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}
import cats.syntax.all.*

import kui.identity.application.IdentityFixtures.*
import kui.identity.domain.{AuthMode, Credentials, UpdateFailure, UpdateRefused, UserDirectory, UserRecord}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.{RoleName, Secret, UserName}
import kui.security.audit.{AuthAuditSink, AuthenticationEvent, AuthenticationRecord, MutationOutcome}
import kui.security.rbac.RbacPolicy
import kui.security.{Principal as SecurityPrincipal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** What signing in with a password does, and — more importantly — what it refuses to do.
  *
  * Every case below is a rule somebody could remove without breaking a screen, which is exactly why they are
  * written down: the refusals are invisible until the day they matter.
  */
final class LoginUseCaseSuite extends KuiIOSuite {

  private def rig(
      accounts: List[kui.identity.domain.UserRecord],
      config: IdentityConfig = formConfig()
  ): IO[(LoginUseCase[IO], FakeDirectory, RecordingAudit, FakeHasher, SingleUseTokens[IO, UserName])] =
    for {
      users <- FakeDirectory.make(accounts)
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
    } yield (
      new LoginUseCase[IO](config, users, hasher, challenges, audit, logger),
      users,
      audit,
      hasher,
      challenges
    )

  test("the right password signs the person in, as a session principal") {
    for {
      (login, _, _, _, _) <- rig(List(account()))
      result <- login(Credentials("ada", Secret("correct horse battery staple")))
    } yield result match {
      case Right(LoginResult.SignedIn(principal)) =>
        assertEquals(principal.name, Ada)
        assertEquals(principal.kind, PrincipalKind.Session)
      case other => fail(s"expected a signed-in principal, got $other")
    }
  }

  test("the login name is matched case-insensitively") {
    for {
      (login, _, _, _, _) <- rig(List(account()))
      result <- login(Credentials("ADA", Secret("correct horse battery staple")))
    } yield result match {
      // The account's own spelling, not the one typed: a principal named `ADA` would be a second identity
      // with its own audit trail for the same person.
      case Right(LoginResult.SignedIn(principal)) =>
        assertEquals(principal.name, Ada)
        assertEquals(principal.kind, PrincipalKind.Session)
      case other => fail(s"expected a signed-in principal, got $other")
    }
  }

  test("roles are resolved once, at login, from the deployment's policy") {
    for {
      (login, _, _, _, _) <- rig(
        List(account(groups = Set("platform"))),
        formConfig(Policy)
      )
      result <- login(Credentials("ada", Secret("correct horse battery staple")))
    } yield result match {
      case Right(LoginResult.SignedIn(principal)) =>
        assertEquals(principal.roles, Set(RoleName.unsafe("operators")))
      case other => fail(s"expected a signed-in principal, got $other")
    }
  }

  test("a group that no role names yields no roles, rather than a failure") {
    for {
      (login, _, _, _, _) <- rig(List(account(groups = Set("interns"))), formConfig(Policy))
      result <- login(Credentials("ada", Secret("correct horse battery staple")))
    } yield result match {
      case Right(LoginResult.SignedIn(principal)) => assertEquals(principal.roles, Set.empty[RoleName])
      case other => fail(s"expected a signed-in principal, got $other")
    }
  }

  test("a wrong password and an unknown account are refused with the same sentence") {
    for {
      (login, _, _, _, _) <- rig(List(account()))
      wrongPassword <- login(Credentials("ada", Secret("hunter2")))
      unknownUser <- login(Credentials("grace", Secret("correct horse battery staple")))
    } yield {
      assertEquals(wrongPassword.left.toOption.map(_.message), Some(LoginUseCase.Refusal.message))
      assertEquals(unknownUser.left.toOption.map(_.message), Some(LoginUseCase.Refusal.message))
      assertEquals(wrongPassword.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
    }
  }

  test("an unknown account still costs a password verification, so timing does not enumerate accounts") {
    for {
      (login, _, _, hasher, _) <- rig(List(account()))
      _ <- login(Credentials("grace", Secret("anything")))
      calls <- hasher.calls.get
    } yield assertEquals(calls, 1)
  }

  test("an overlong password is refused before user lookup or hashing for both known and unknown accounts") {
    val overlong = Secret("x" * (kui.identity.domain.PasswordRules.MaximumLength + 1))
    for {
      backing <- FakeDirectory.make(List(account()))
      lookups <- IO.ref(0)
      countingUsers = new UserDirectory[IO] {
        def find(username: String): IO[Option[UserRecord]] =
          lookups.update(_ + 1) *> backing.find(username)
        def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] = backing.update(record)
      }
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      login = new LoginUseCase[IO](formConfig(), countingUsers, hasher, challenges, audit, logger)
      knownResult <- login(Credentials("ada", overlong))
      unknownResult <- login(Credentials("ghost", overlong))
      findCalls <- lookups.get
      hashCalls <- hasher.calls.get
      entries <- audit.entries.get
    } yield {
      assertEquals(knownResult, Left(LoginUseCase.Refusal))
      assertEquals(unknownResult, Left(LoginUseCase.Refusal))
      assertEquals(findCalls, 0)
      assertEquals(hashCalls, 0)
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused, MutationOutcome.Refused))
      assertEquals(entries.map(_.subject), List("ada", "ghost"))
    }
  }

  test("a password at exactly PasswordRules.MaximumLength still runs normal verification") {
    val atLimit = Secret("x" * kui.identity.domain.PasswordRules.MaximumLength)
    for {
      (login, _, _, hasher, _) <- rig(List(account()))
      result <- login(Credentials("ada", atLimit))
      hashCalls <- hasher.calls.get
    } yield {
      assertEquals(result, Left(LoginUseCase.Refusal))
      assertEquals(hashCalls, 1)
    }
  }

  test("an account that must change its password gets a challenge and no principal") {
    for {
      (login, _, _, _, challenges) <- rig(List(account(mustChangePassword = true)))
      result <- login(Credentials("ada", Secret("correct horse battery staple")))
      redeemed <- result match {
        case Right(LoginResult.MustChangePassword(challenge)) => challenges.redeem(challenge, Now)
        case other => fail(s"expected a required password change, got $other")
      }
    } yield assertEquals(redeemed, Some(Ada))
  }

  test("signing in when authentication is disabled is refused, not quietly allowed") {
    for {
      (login, _, _, _, _) <- rig(
        List(account()),
        IdentityConfig(AuthMode.Disabled, None, RbacPolicy.Disabled)
      )
      result <- login(Credentials("ada", Secret("correct horse battery staple")))
    } yield assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unsupported))
  }

  test("signing in when the deployment uses a provider is refused for the same reason") {
    for {
      (login, _, _, _, _) <- rig(
        List(account()),
        IdentityConfig(AuthMode.Oidc, None, RbacPolicy.Disabled)
      )
      result <- login(Credentials("ada", Secret("correct horse battery staple")))
    } yield assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unsupported))
  }

  // -----------------------------------------------------------------------------------------------
  // The audit trail
  // -----------------------------------------------------------------------------------------------

  test("every outcome leaves exactly one audit record") {
    for {
      (login, _, audit, _, _) <- rig(List(account()))
      _ <- login(Credentials("ada", Secret("correct horse battery staple")))
      _ <- login(Credentials("ada", Secret("hunter2")))
      entries <- audit.entries.get
    } yield {
      assertEquals(entries.size, 2)
      assertEquals(entries.map(_.event), List(AuthenticationEvent.Login, AuthenticationEvent.Login))
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Refused))
    }
  }

  test("a refused sign-in records the name that was attempted and nobody as the principal") {
    for {
      (login, _, audit, _, _) <- rig(List(account()))
      _ <- login(Credentials("root", Secret("hunter2")))
      entries <- audit.entries.get
    } yield {
      assertEquals(entries.map(_.subject), List("root"))
      assertEquals(entries.map(_.principal), List(SecurityPrincipal.Anonymous))
    }
  }

  test("no audit record carries the password or a reason a refusal could be enumerated from") {
    for {
      (login, _, audit, _, _) <- rig(List(account()))
      _ <- login(Credentials("root", Secret("hunter2")))
      _ <- login(Credentials("ada", Secret("hunter2")))
      entries <- audit.entries.get
    } yield {
      val rendered = entries.map(entry => (entry.detail.values.toList :+ entry.subject).mkString(" "))
      assert(rendered.forall(!_.contains("hunter2")), rendered.toString)
      // "no such user" and "wrong password" must be indistinguishable in the trail.
      assert(rendered.forall(line => !line.contains("password") && !line.contains("user")), rendered.toString)
      assertEquals(entries.map(_.outcome).distinct, List(MutationOutcome.Refused))
    }
  }

  test("a successful sign-in records the principal, and how many roles it resolved") {
    for {
      (login, _, audit, _, _) <- rig(List(account(groups = Set("platform"))), formConfig(Policy))
      _ <- login(Credentials("ada", Secret("correct horse battery staple")))
      entries <- audit.entries.get
    } yield {
      assertEquals(entries.map(_.principal.name), List(Ada))
      assertEquals(entries.flatMap(_.detail.get("roles")), List("1"))
    }
  }

  test("a failing audit sink does not turn login success, password-change challenge, or refusal into a 500") {
    val brokenAudit = new AuthAuditSink[IO] {
      def record(entry: AuthenticationRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException("audit sink unavailable"))
    }
    for {
      users <- FakeDirectory.make(
        List(
          account(name = UserName.unsafe("ada"), mustChangePassword = false),
          account(name = UserName.unsafe("grace"), mustChangePassword = true)
        )
      )
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      login = new LoginUseCase[IO](formConfig(), users, hasher, challenges, brokenAudit, logger)
      signedIn <- login(Credentials("ada", Secret("correct horse battery staple")))
      mustChange <- login(Credentials("grace", Secret("correct horse battery staple")))
      refused <- login(Credentials("ada", Secret("wrong password")))
    } yield {
      assert(
        signedIn.exists {
          case LoginResult.SignedIn(p) => p.name.value == "ada"
          case _ => false
        },
        signedIn.toString
      )
      assert(
        mustChange.exists {
          case LoginResult.MustChangePassword(_) => true
          case _ => false
        },
        mustChange.toString
      )
      assertEquals(refused, Left(LoginUseCase.Refusal))
    }
  }

  test("a failing logger on refusal still writes the audit record and returns the typed refusal") {
    for {
      users <- FakeDirectory.make(List(account()))
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      failingLogger = new FailingStructuredLogger[IO](new RuntimeException("log appender broken"))
      login = new LoginUseCase[IO](formConfig(), users, hasher, challenges, audit, failingLogger)
      wrongPassword <- login(Credentials("ada", Secret("hunter2")))
      unknownUser <- login(Credentials("ghost", Secret("hunter2")))
      entries <- audit.entries.get
    } yield {
      assertEquals(wrongPassword, Left(LoginUseCase.Refusal))
      assertEquals(unknownUser, Left(LoginUseCase.Refusal))
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused, MutationOutcome.Refused))
      assertEquals(entries.map(_.subject), List("ada", "ghost"))
    }
  }

  test("a cancellation requested while recording a login audit entry still completes the audit write") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        auditCanceled <- Ref.of[IO, Boolean](false)
        records <- Ref.of[IO, List[AuthenticationRecord]](Nil)
        users <- FakeDirectory.make(List(account()))
        hasher <- FakeHasher.make
        challenges <- SingleUseTokens.make[IO, UserName]()
        logger <- FakeStructuredLogger[IO]
        blockingAudit = new AuthAuditSink[IO] {
          def record(entry: AuthenticationRecord): IO[Unit] =
            (auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry))
              .onCancel(auditCanceled.set(true))
        }
        login = new LoginUseCase[IO](formConfig(), users, hasher, challenges, blockingAudit, logger)
        running <- login(Credentials("ada", Secret("correct horse battery staple"))).start
        _ <- auditStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        wasCanceled <- auditCanceled.get
        entries <- records.get
      } yield {
        assertEquals(wasCanceled, false, "login audit write must be uncancelable")
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Succeeded))
      }
    }
  }

  test("refused sign-in logs hash auth.subject so mistyped passwords never enter INFO logs (SEC-22)") {
    val injected = "alice\r\nforged\t\u001b[31m\u007f\u0085\u009b\u2028\u2029bob"
    // 511 ASCII chars + 2-char surrogate pair = 513 UTF-16 code units; cap at 512 must drop the split pair.
    val overlongWithSurrogate = ("u" * 511) + "\uD83D\uDE00" + "tail"
    val mistypedPassword = "S3cr3t-Password-Typed-In-Username!"
    val overlongPassword = Secret("x" * (kui.identity.domain.PasswordRules.MaximumLength + 1))

    for {
      users <- FakeDirectory.make(List(account()))
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      login = new LoginUseCase[IO](formConfig(), users, hasher, challenges, audit, logger)
      _ <- login(Credentials("ada", Secret("wrong-password")))
      _ <- login(Credentials(mistypedPassword, Secret("wrong-password")))
      _ <- login(Credentials(overlongWithSurrogate, overlongPassword))
      entries <- logger.entries
    } yield {
      val subjects = entries.filter(_.level == "info").flatMap(_.context.get("auth.subject"))
      assertEquals(subjects.size, 3)
      subjects.foreach { subject =>
        assert(subject.startsWith("sha256:") && subject.length == 23, subject)
        assert(!subject.contains("ada"), subject)
        assert(!subject.contains(mistypedPassword), subject)
      }
      // Verify IdentityLogSanitizer directly still escapes control characters and caps without splitting surrogates.
      val sanitizedInjected = IdentityLogSanitizer.sanitize(injected)
      assertEquals(
        sanitizedInjected,
        "alice\\r\\nforged\\t\\u001b[31m\\u007f\\u0085\\u009b\\u2028\\u2029bob"
      )
      val sanitizedOverlong = IdentityLogSanitizer.sanitize(overlongWithSurrogate)
      assertEquals(sanitizedOverlong, ("u" * 511) + "...(truncated)")
      assert(!sanitizedOverlong.exists(Character.isHighSurrogate), sanitizedOverlong)
    }
  }
}

/** What the forced password change does, and what it will not do without proof. */
final class ChangePasswordUseCaseSuite extends KuiIOSuite {

  private def rig(
      writable: Boolean = true
  ): IO[(LoginUseCase[IO], ChangePasswordUseCase[IO], FakeDirectory, RecordingAudit)] =
    for {
      users <- FakeDirectory.make(List(account(mustChangePassword = true)), writable)
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      config = formConfig()
    } yield (
      new LoginUseCase[IO](config, users, hasher, challenges, audit, logger),
      new ChangePasswordUseCase[IO](config, users, hasher, challenges, audit),
      users,
      audit
    )

  private def challengeFrom(result: Either[kui.kernel.error.KuiError, LoginResult]): Secret[String] =
    result match {
      case Right(LoginResult.MustChangePassword(challenge)) => challenge
      case other => fail(s"expected a required password change, got $other")
    }

  test("a challenge from a login sets the new password and clears the forced change") {
    for {
      (login, change, users, _) <- rig()
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      changed <- change(challengeFrom(first), Secret("a much longer new password"))
      stored <- users.snapshot
      second <- login(Credentials("ada", Secret("a much longer new password")))
    } yield {
      assertEquals(changed, Right(()))
      assertEquals(stored.get("ada").map(_.mustChangePassword), Some(false))
      assert(
        second.exists {
          case LoginResult.SignedIn(_) => true
          case _ => false
        },
        second.toString
      )
    }
  }

  test("a challenge is single use: the second attempt is refused") {
    for {
      (login, change, _, _) <- rig()
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      challenge = challengeFrom(first)
      _ <- change(challenge, Secret("a much longer new password"))
      again <- change(challenge, Secret("another much longer password"))
    } yield assertEquals(again.left.toOption.map(_.message), Some(ChangePasswordUseCase.Refusal.message))
  }

  test("a challenge nobody issued is refused") {
    for {
      (_, change, _, _) <- rig()
      result <- change(Secret("invented"), Secret("a much longer new password"))
    } yield assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
  }

  test("a new password that breaks the length rule is refused before anything is redeemed") {
    for {
      (login, change, users, _) <- rig()
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      challenge = challengeFrom(first)
      tooShort <- change(challenge, Secret("short"))
      // The challenge survives, because it was never redeemed: the caller can try again with a longer one.
      retried <- change(challenge, Secret("a much longer new password"))
      stored <- users.snapshot
    } yield {
      assertEquals(tooShort.left.toOption.map(_.code), Some(ErrorCode.Validation))
      assertEquals(retried, Right(()))
      assertEquals(stored.get("ada").map(_.mustChangePassword), Some(false))
    }
  }

  test("a deployment with nowhere to save the change says so, and says what to configure") {
    for {
      (login, change, _, audit) <- rig(writable = false)
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      result <- change(challengeFrom(first), Secret("a much longer new password"))
      entries <- audit.entries.get
    } yield {
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unsupported))
      assert(result.left.toOption.exists(_.message.contains("file")), result.toString)
      // The failed attempt is in the trail too: an audit that only records successes cannot answer
      // "did anybody try to change that password".
      assertEquals(
        entries.filter(_.event == AuthenticationEvent.PasswordChange).map(_.outcome),
        List(MutationOutcome.Failed)
      )
    }
  }

  test("changing a password when authentication is disabled is refused") {
    for {
      users <- FakeDirectory.make(List(account()))
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      change = new ChangePasswordUseCase[IO](
        IdentityConfig(AuthMode.Disabled, None, RbacPolicy.Disabled),
        users,
        hasher,
        challenges,
        audit
      )
      result <- change(Secret("anything"), Secret("a much longer new password"))
    } yield assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unsupported))
  }

  test("ChangePasswordUseCase maps each UpdateFailure to its HTTP error taxonomy and audit outcome") {
    val cases = List(
      (
        UpdateFailure.ReadOnly("file-backed accounts"),
        ApplicationError.Refused(ErrorCode.Unsupported, "file-backed accounts"),
        MutationOutcome.Failed
      ),
      (
        UpdateFailure.NotConfigured("no metadata store configured"),
        ApplicationError.Refused(ErrorCode.StoreNotConfigured, "no metadata store configured"),
        MutationOutcome.Failed
      ),
      (
        UpdateFailure.Conflict("concurrent password update"),
        ApplicationError.Refused(ErrorCode.ConfigVersionConflict, "concurrent password update"),
        MutationOutcome.Failed
      ),
      (
        UpdateFailure.Timeout("metadata store write timed out"),
        InfrastructureError.Remote(ErrorCode.Timeout, "metadata store write timed out", Nil),
        MutationOutcome.Unknown
      ),
      (
        UpdateFailure.Unavailable("metadata store unreachable"),
        InfrastructureError.Remote(ErrorCode.StoreUnavailable, "metadata store unreachable", Nil),
        MutationOutcome.Failed
      )
    )

    cases.traverse_ { (failure, expectedError, expectedOutcome) =>
      val failingUsers = new UserDirectory[IO] {
        def find(username: String): IO[Option[UserRecord]] =
          IO.pure(Option.when(username.equalsIgnoreCase(Ada.value))(account(mustChangePassword = true)))
        def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] =
          IO.pure(Left(UpdateRefused(failure.message)))
        override def updateOutcome(record: UserRecord)(using Functor[IO]): IO[Either[UpdateFailure, Unit]] =
          IO.pure(Left(failure))
      }

      for {
        audit <- RecordingAudit.make
        hasher <- FakeHasher.make
        challenges <- SingleUseTokens.make[IO, UserName]()
        logger <- FakeStructuredLogger[IO]
        config = formConfig()
        login = new LoginUseCase[IO](config, failingUsers, hasher, challenges, audit, logger)
        change = new ChangePasswordUseCase[IO](config, failingUsers, hasher, challenges, audit)
        first <- login(Credentials("ada", Secret("correct horse battery staple")))
        result <- change(challengeFrom(first), Secret("a much longer new password"))
        entries <- audit.entries.get
      } yield {
        assertEquals(result, Left(expectedError), clue = s"failure=$failure")
        assertEquals(
          entries.filter(_.event == AuthenticationEvent.PasswordChange).map(_.outcome),
          List(expectedOutcome),
          clue = s"failure=$failure"
        )
      }
    }
  }

  test("an in-flight cancellation during password persistence records Unknown") {
    for {
      writeStarted <- Deferred[IO, Unit]
      blockingUsers = new UserDirectory[IO] {
        def find(username: String): IO[Option[UserRecord]] =
          IO.pure(Option.when(username.equalsIgnoreCase(Ada.value))(account(mustChangePassword = true)))
        def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] =
          writeStarted.complete(()) >> IO.never
      }
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      config = formConfig()
      login = new LoginUseCase[IO](config, blockingUsers, hasher, challenges, audit, logger)
      change = new ChangePasswordUseCase[IO](config, blockingUsers, hasher, challenges, audit)
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      running <- change(challengeFrom(first), Secret("a much longer new password")).start
      _ <- writeStarted.get
      _ <- running.cancel
      outcome <- running.join
      entries <- audit.entries.get
    } yield {
      assert(outcome.isCanceled, s"expected canceled fiber, got $outcome")
      assertEquals(
        entries.filter(_.event == AuthenticationEvent.PasswordChange).map(_.outcome),
        List(MutationOutcome.Unknown)
      )
    }
  }

  test("a cancellation requested while recording a succeeded password change still records Succeeded once") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        auditCanceled <- Ref.of[IO, Boolean](false)
        records <- Ref.of[IO, List[AuthenticationRecord]](Nil)
        users <- FakeDirectory.make(List(account(mustChangePassword = true)))
        hasher <- FakeHasher.make
        challenges <- SingleUseTokens.make[IO, UserName]()
        logger <- FakeStructuredLogger[IO]
        blockingAudit = new AuthAuditSink[IO] {
          def record(entry: AuthenticationRecord): IO[Unit] =
            if entry.event == AuthenticationEvent.PasswordChange then
              (auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry))
                .onCancel(auditCanceled.set(true))
            else records.update(_ :+ entry)
        }
        config = formConfig()
        login = new LoginUseCase[IO](config, users, hasher, challenges, blockingAudit, logger)
        change = new ChangePasswordUseCase[IO](config, users, hasher, challenges, blockingAudit)
        first <- login(Credentials("ada", Secret("correct horse battery staple")))
        running <- change(challengeFrom(first), Secret("a much longer new password")).start
        _ <- auditStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        wasCanceled <- auditCanceled.get
        entries <- records.get
      } yield {
        assertEquals(wasCanceled, false, "audit write must be uncancelable")
        assertEquals(
          entries.filter(_.event == AuthenticationEvent.PasswordChange).map(_.outcome),
          List(MutationOutcome.Succeeded)
        )
      }
    }
  }

  test("an uncaught persistence error records Failed and rethrows the original exception") {
    val boom = new IllegalStateException("metadata store exploded")
    val explodingUsers = new UserDirectory[IO] {
      def find(username: String): IO[Option[UserRecord]] =
        IO.pure(Option.when(username.equalsIgnoreCase(Ada.value))(account(mustChangePassword = true)))
      def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] =
        IO.raiseError(boom)
    }

    for {
      audit <- RecordingAudit.make
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      config = formConfig()
      login = new LoginUseCase[IO](config, explodingUsers, hasher, challenges, audit, logger)
      change = new ChangePasswordUseCase[IO](config, explodingUsers, hasher, challenges, audit)
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      raised <- change(challengeFrom(first), Secret("a much longer new password")).attempt
      entries <- audit.entries.get
    } yield {
      assert(raised.left.exists(_ eq boom), s"expected original throwable $boom, got $raised")
      assertEquals(
        entries.filter(_.event == AuthenticationEvent.PasswordChange).map(_.outcome),
        List(MutationOutcome.Failed)
      )
    }
  }

  test("a failing audit sink never turns a committed password change or failure into a sink error") {
    val sinkBoom = new IllegalStateException("audit disk full")
    val brokenAudit = new AuthAuditSink[IO] {
      def record(entry: AuthenticationRecord): IO[Unit] =
        if entry.event == AuthenticationEvent.PasswordChange then IO.raiseError(sinkBoom)
        else IO.unit
    }
    val boom = new IllegalStateException("store failed")
    val explodingUsers = new UserDirectory[IO] {
      def find(username: String): IO[Option[UserRecord]] =
        IO.pure(Option.when(username.equalsIgnoreCase(Ada.value))(account(mustChangePassword = true)))
      def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] =
        IO.raiseError(boom)
    }

    for {
      users <- FakeDirectory.make(List(account(mustChangePassword = true)))
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      logger <- FakeStructuredLogger[IO]
      config = formConfig()
      login = new LoginUseCase[IO](config, users, hasher, challenges, brokenAudit, logger)
      change = new ChangePasswordUseCase[IO](config, users, hasher, challenges, brokenAudit)
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      changed <- change(challengeFrom(first), Secret("a much longer new password"))
      stored <- users.snapshot

      challenges2 <- SingleUseTokens.make[IO, UserName]()
      login2 = new LoginUseCase[IO](config, explodingUsers, hasher, challenges2, brokenAudit, logger)
      change2 = new ChangePasswordUseCase[IO](config, explodingUsers, hasher, challenges2, brokenAudit)
      first2 <- login2(Credentials("ada", Secret("correct horse battery staple")))
      raised <- change2(challengeFrom(first2), Secret("a much longer new password")).attempt
    } yield {
      assertEquals(changed, Right(()))
      assertEquals(stored.get("ada").map(_.mustChangePassword), Some(false))
      assert(raised.left.exists(_ eq boom), s"sink error masked persistence error: $raised")
    }
  }

  test(
    "refused password changes (unissued, replayed, and missing account) emit Refused audit records without echoing the challenge"
  ) {
    val unissuedSecret = "secret-unissued-challenge-canary-001"
    for {
      (login, change, users, audit) <- rig()
      // 1. Unissued challenge
      unissuedResult <- change(Secret(unissuedSecret), Secret("a much longer new password"))
      // 2. Replayed challenge
      first <- login(Credentials("ada", Secret("correct horse battery staple")))
      challenge1 = challengeFrom(first)
      succeeded <- change(challenge1, Secret("a much longer new password"))
      replayed <- change(challenge1, Secret("another much longer password"))
      // 3. Missing account after challenge issuance
      usersAfterReload <- FakeDirectory.make(Nil)
      challenges2 <- SingleUseTokens.make[IO, UserName]()
      hasher <- FakeHasher.make
      audit2 <- RecordingAudit.make
      now <- IO.realTimeInstant
      missingAccountChallenge <- challenges2.issue(Ada, now)
      changeMissing = new ChangePasswordUseCase[IO](
        formConfig(),
        usersAfterReload,
        hasher,
        challenges2,
        audit2
      )
      missingResult <- changeMissing(missingAccountChallenge, Secret("a much longer new password"))
      entries <- audit.entries.get
      missingEntries <- audit2.entries.get
      _ <- users.snapshot
    } yield {
      assertEquals(unissuedResult, Left(ChangePasswordUseCase.Refusal))
      assertEquals(succeeded, Right(()))
      assertEquals(replayed, Left(ChangePasswordUseCase.Refusal))
      assertEquals(missingResult, Left(ChangePasswordUseCase.Refusal))

      val passwordChangeEntries = entries.filter(_.event == AuthenticationEvent.PasswordChange)
      assertEquals(
        passwordChangeEntries.map(e => (e.subject, e.principal, e.outcome)),
        List(
          ("unknown", SecurityPrincipal.Anonymous, MutationOutcome.Refused),
          (Ada.value, SecurityPrincipal(Ada, Set.empty, PrincipalKind.Session), MutationOutcome.Succeeded),
          ("unknown", SecurityPrincipal.Anonymous, MutationOutcome.Refused)
        )
      )
      passwordChangeEntries.foreach { entry =>
        val rendered = (entry.detail.values.toList :+ entry.subject).mkString(" ")
        assert(!rendered.contains(unissuedSecret), s"unissued challenge leaked into audit: $entry")
        assert(!rendered.contains(challenge1.value), s"replayed challenge leaked into audit: $entry")
      }

      assertEquals(
        missingEntries.map(e => (e.event, e.subject, e.principal, e.outcome)),
        List(
          (
            AuthenticationEvent.PasswordChange,
            Ada.value,
            SecurityPrincipal.Anonymous,
            MutationOutcome.Refused
          )
        )
      )
      missingEntries.foreach { entry =>
        val rendered = (entry.detail.values.toList :+ entry.subject).mkString(" ")
        assert(
          !rendered.contains(missingAccountChallenge.value),
          s"missing-account challenge leaked into audit: $entry"
        )
      }
    }
  }

  test("a failing audit sink on a refused password change still returns the typed refusal") {
    val brokenAudit = new AuthAuditSink[IO] {
      def record(entry: AuthenticationRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException("audit sink down"))
    }
    for {
      users <- FakeDirectory.make(Nil)
      hasher <- FakeHasher.make
      challenges <- SingleUseTokens.make[IO, UserName]()
      now <- IO.realTimeInstant
      issued <- challenges.issue(Ada, now)
      change = new ChangePasswordUseCase[IO](formConfig(), users, hasher, challenges, brokenAudit)
      unissued <- change(Secret("never-issued"), Secret("a much longer new password"))
      missing <- change(issued, Secret("a much longer new password"))
    } yield {
      assertEquals(unissued, Left(ChangePasswordUseCase.Refusal))
      assertEquals(missing, Left(ChangePasswordUseCase.Refusal))
    }
  }

  test("cancellation during challenge redemption, user lookup, or password hashing records Failed") {
    TestControl.executeEmbed {
      for {
        // 1. Cancellation during users.find after challenge redemption
        findStarted <- Deferred[IO, Unit]
        blockingFindUsers = new UserDirectory[IO] {
          def find(username: String): IO[Option[UserRecord]] = findStarted.complete(()) >> IO.never
          def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] = IO.pure(Right(()))
        }
        hasher1 <- FakeHasher.make
        challenges1 <- SingleUseTokens.make[IO, UserName]()
        audit1 <- RecordingAudit.make
        now1 <- IO.realTimeInstant
        c1 <- challenges1.issue(Ada, now1)
        change1 = new ChangePasswordUseCase[IO](formConfig(), blockingFindUsers, hasher1, challenges1, audit1)
        f1 <- change1(c1, Secret("a much longer new password")).start
        _ <- findStarted.get
        _ <- f1.cancel
        out1 <- f1.join
        entries1 <- audit1.entries.get

        // 2. Cancellation during blocking PBKDF2 hasher.hash (before updateOutcome)
        hashStarted <- Deferred[IO, Unit]
        users2 <- FakeDirectory.make(List(account(mustChangePassword = true)))
        blockingHasher = new kui.identity.domain.PasswordHasher[IO] {
          def hash(password: Secret[String]): IO[kui.identity.domain.PasswordHash] =
            hashStarted.complete(()) >> IO.never
          def verify(password: Secret[String], expected: kui.identity.domain.PasswordHash): IO[Boolean] =
            IO.pure(true)
        }
        challenges2 <- SingleUseTokens.make[IO, UserName]()
        audit2 <- RecordingAudit.make
        now2 <- IO.realTimeInstant
        c2 <- challenges2.issue(Ada, now2)
        change2 = new ChangePasswordUseCase[IO](formConfig(), users2, blockingHasher, challenges2, audit2)
        f2 <- change2(c2, Secret("a much longer new password")).start
        _ <- hashStarted.get
        _ <- f2.cancel
        out2 <- f2.join
        entries2 <- audit2.entries.get

        // 3. Cancellation arriving while challenges.redeem is in progress
        redeemStarted <- Deferred[IO, Unit]
        releaseRedeem <- Deferred[IO, Unit]
        findCalls <- Ref.of[IO, Int](0)
        backingChallenges <- SingleUseTokens.make[IO, UserName]()
        gatedChallenges = new SingleUseTokens[IO, UserName] {
          def issue(payload: UserName, now: java.time.Instant): IO[Secret[String]] =
            backingChallenges.issue(payload, now)
          def mint: IO[Secret[String]] = backingChallenges.mint
          def remember(token: Secret[String], payload: UserName, now: java.time.Instant): IO[Unit] =
            backingChallenges.remember(token, payload, now)
          def redeem(token: Secret[String], now: java.time.Instant): IO[Option[UserName]] =
            redeemStarted.complete(()) >> releaseRedeem.get >> backingChallenges.redeem(token, now)
        }
        countingUsers = new UserDirectory[IO] {
          def find(username: String): IO[Option[UserRecord]] =
            findCalls.update(_ + 1).as(Some(account(mustChangePassword = true)))
          def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] = IO.pure(Right(()))
        }
        audit3 <- RecordingAudit.make
        now3 <- IO.realTimeInstant
        c3 <- gatedChallenges.issue(Ada, now3)
        change3 = new ChangePasswordUseCase[IO](
          formConfig(),
          countingUsers,
          hasher1,
          gatedChallenges,
          audit3
        )
        f3 <- change3(c3, Secret("a much longer new password")).start
        _ <- redeemStarted.get
        cancelling3 <- f3.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseRedeem.complete(())
        _ <- cancelling3.joinWithNever
        out3 <- f3.join
        finds3 <- findCalls.get
        entries3 <- audit3.entries.get
      } yield {
        assert(out1.isCanceled, s"expected find fiber canceled, got $out1")
        assertEquals(
          entries1.map(e => (e.event, e.subject, e.principal, e.outcome)),
          List(
            (
              AuthenticationEvent.PasswordChange,
              Ada.value,
              SecurityPrincipal.Anonymous,
              MutationOutcome.Failed
            )
          )
        )

        assert(out2.isCanceled, s"expected hash fiber canceled, got $out2")
        assertEquals(
          entries2.map(e => (e.event, e.subject, e.principal, e.outcome)),
          List(
            (
              AuthenticationEvent.PasswordChange,
              Ada.value,
              SecurityPrincipal(Ada, Set.empty, PrincipalKind.Session),
              MutationOutcome.Failed
            )
          )
        )

        assert(out3.isCanceled, s"expected redeem fiber canceled, got $out3")
        assertEquals(finds3, 0, "users.find must not run when canceled during challenge redemption")
        assertEquals(
          entries3.map(e => (e.event, e.subject, e.principal, e.outcome)),
          List(
            (
              AuthenticationEvent.PasswordChange,
              Ada.value,
              SecurityPrincipal.Anonymous,
              MutationOutcome.Failed
            )
          )
        )
      }
    }
  }

  test(
    "async errors and synchronous throws during find, hash, or updateOutcome record Failed and preserve throwable identity"
  ) {
    val findSyncBoom = new IllegalStateException("sync find boom")
    val hashAsyncBoom = new IllegalStateException("async hash boom")
    val hashSyncBoom = new IllegalArgumentException("sync hash boom")
    val updateSyncBoom = new IllegalStateException("sync updateOutcome boom")

    def runWith(
        users: UserDirectory[IO],
        hasher: kui.identity.domain.PasswordHasher[IO]
    ): IO[(Either[Throwable, Either[kui.kernel.error.KuiError, Unit]], List[AuthenticationRecord])] =
      for {
        challenges <- SingleUseTokens.make[IO, UserName]()
        audit <- RecordingAudit.make
        now <- IO.realTimeInstant
        c <- challenges.issue(Ada, now)
        change = new ChangePasswordUseCase[IO](formConfig(), users, hasher, challenges, audit)
        raised <- change(c, Secret("a much longer new password")).attempt
        entries <- audit.entries.get
      } yield (raised, entries)

    val syncFindUsers = new UserDirectory[IO] {
      def find(username: String): IO[Option[UserRecord]] = throw findSyncBoom
      def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] = IO.pure(Right(()))
    }
    val syncUpdateUsers = new UserDirectory[IO] {
      def find(username: String): IO[Option[UserRecord]] =
        IO.pure(Some(account(mustChangePassword = true)))
      def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] = IO.pure(Right(()))
      override def updateOutcome(record: UserRecord)(using Functor[IO]): IO[Either[UpdateFailure, Unit]] =
        throw updateSyncBoom
    }
    def explodingHasher(boom: Throwable, sync: Boolean): kui.identity.domain.PasswordHasher[IO] =
      new kui.identity.domain.PasswordHasher[IO] {
        def hash(password: Secret[String]): IO[kui.identity.domain.PasswordHash] =
          if sync then throw boom else IO.raiseError(boom)
        def verify(password: Secret[String], expected: kui.identity.domain.PasswordHash): IO[Boolean] =
          IO.pure(true)
      }

    for {
      okHasher <- FakeHasher.make
      okUsers <- FakeDirectory.make(List(account(mustChangePassword = true)))
      r1 <- runWith(syncFindUsers, okHasher)
      r2 <- runWith(okUsers, explodingHasher(hashAsyncBoom, sync = false))
      r3 <- runWith(okUsers, explodingHasher(hashSyncBoom, sync = true))
      r4 <- runWith(syncUpdateUsers, okHasher)
    } yield {
      assert(r1._1.left.exists(_ eq findSyncBoom), r1._1.toString)
      assertEquals(r1._2.map(_.outcome), List(MutationOutcome.Failed))
      assert(r2._1.left.exists(_ eq hashAsyncBoom), r2._1.toString)
      assertEquals(r2._2.map(_.outcome), List(MutationOutcome.Failed))
      assert(r3._1.left.exists(_ eq hashSyncBoom), r3._1.toString)
      assertEquals(r3._2.map(_.outcome), List(MutationOutcome.Failed))
      assert(r4._1.left.exists(_ eq updateSyncBoom), r4._1.toString)
      assertEquals(r4._2.map(_.outcome), List(MutationOutcome.Failed))
    }
  }
}

/** The permission answer, which is the one thing four microfrontends all read. */
final class PermissionsUseCaseSuite extends KuiIOSuite {

  private val anonymous: SecurityPrincipal = SecurityPrincipal.Anonymous

  test("a deployment with no roles answers a wildcard grant per resource, not an empty list") {
    val permissions = new PermissionsUseCase[IO](IdentityConfig.Disabled)

    permissions(anonymous).map { answer =>
      val grants = answer.fold(error => fail(error.message), identity)
      assertEquals(grants.size, kui.security.rbac.Resource.values.length)
      assert(grants.forall(_.clusters == kui.security.rbac.ClusterScope.Every), grants.toString)
    }
  }

  test("a deployment with roles answers what the principal's roles grant") {
    val permissions = new PermissionsUseCase[IO](formConfig(Policy))
    val operator = SecurityPrincipal(Ada, Set(RoleName.unsafe("operators")), PrincipalKind.Session)

    permissions(operator).map { answer =>
      val grants = answer.fold(error => fail(error.message), identity)
      assertEquals(grants.map(_.permission.resource), List(kui.security.rbac.Resource.Topic))
    }
  }

  test("a principal whose roles grant nothing gets nothing, which is different from getting everything") {
    val permissions = new PermissionsUseCase[IO](formConfig(Policy))

    permissions(anonymous).map(answer =>
      assertEquals(answer.fold(error => fail(error.message), identity), Nil)
    )
  }

  test("the settings answer carries no credential, only a mode, a label and a flag") {
    val settings = new SettingsUseCase[IO](
      IdentityConfig(AuthMode.Oidc, Some(ProviderSummary("Example")), Policy)
    )

    settings().map { answer =>
      val value = answer.fold(error => fail(error.message), identity)
      assertEquals(value, AuthSettings(AuthMode.Oidc, Some(ProviderSummary("Example")), rbacEnabled = true))
    }
  }
}
