package kui.identity.application

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl

import kui.identity.application.IdentityFixtures.*
import kui.identity.domain.{AuthMode, Identity}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{RoleName, Secret, UserName}
import kui.security.audit.{AuthAuditSink, AuthenticationEvent, AuthenticationRecord, MutationOutcome}
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The provider sign-in, and the four rules W11-A1 found nothing asserting.
  *
  * Until this file existed `OidcLoginUseCase` had **no suite at all**: deleting the `state` check, both mode
  * gates and the role-subject attribution each left `./mill services.identity.__.test` and
  * `./mill apps.allinone.test` entirely green. The file's own scaladoc calls the `state` check "the whole
  * security story" of the flow, which is what made it worth writing these rather than a coverage number.
  */
final class OidcLoginUseCaseSuite extends KuiIOSuite {

  private val ada: Identity = Identity(UserName.unsafe("ada@example.com"), Set("platform"))

  /** A provider that counts how many times it was asked to exchange a code.
    *
    * The count is the point of the first case below: refusing a forged callback *after* the exchange would
    * still be a refusal, and would still have handed an attacker's authorization code to the provider on this
    * deployment's client credentials. The rule is that the exchange never happens.
    */
  final private class CountingProvider(
      val starts: Ref[IO, List[String]],
      val completions: Ref[IO, List[(String, PendingLogin)]]
  ) extends OidcProviderPort[IO] {

    def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
      starts
        .update(_ :+ state)
        .as(Right(("https://accounts.example.com/authorize?state=" + state, waiting)))

    def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
      completions.update(_ :+ (code, pending)).as(Right(ada))
  }

  private val waiting: PendingLogin = PendingLogin("the-nonce", Secret("the-verifier"))

  private def provider: IO[CountingProvider] =
    for {
      starts <- Ref.of[IO, List[String]](Nil)
      completions <- Ref.of[IO, List[(String, PendingLogin)]](Nil)
    } yield new CountingProvider(starts, completions)

  private def oidcConfig(policy: RbacPolicy = RbacPolicy.Disabled): IdentityConfig =
    IdentityConfig(AuthMode.Oidc, Some(ProviderSummary("Example")), policy)

  private def rig(
      config: IdentityConfig = oidcConfig()
  ): IO[(OidcLoginUseCase[IO], CountingProvider, SingleUseTokens[IO, PendingLogin], RecordingAudit)] =
    for {
      port <- provider
      pending <- SingleUseTokens.make[IO, PendingLogin]()
      audit <- RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
    } yield (new OidcLoginUseCase[IO](config, port, pending, audit, logger), port, pending, audit)

  // -----------------------------------------------------------------------------------------------

  test("a callback whose state this process never issued is refused, and no code is exchanged for it") {
    // W11-A1 mutation I13: replacing the `None` branch with an exchange against an empty `PendingLogin`
    // left `services.identity.__.test` (1,186 targets) and `apps.allinone.test` green. That branch is the
    // classic OAuth login-CSRF defence: without it an attacker's authorization code, delivered to a
    // signed-in operator's browser, quietly re-signs that operator in as the attacker.
    rig().flatMap { (useCase, port, _, audit) =>
      for {
        result <- useCase.complete("an-attackers-code", Secret("a-state-nobody-issued"))
        exchanged <- port.completions.get
        recorded <- audit.entries.get
      } yield {
        assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
        assertEquals(
          result.left.toOption.map(_.message),
          Some(OidcLoginUseCase.Refusal.message),
          "the refusal says which check failed"
        )
        // The whole point: refused *before* any HTTP call, so the code is never presented to the provider.
        assertEquals(exchanged, Nil, "an unaccounted-for callback still reached the token exchange")
        // And it leaves a trace, because a forged callback is exactly the event an operator wants to see.
        assertEquals(recorded.map(_.event), List(AuthenticationEvent.OidcCallback))
      }
    }
  }

  test("a state is single use, so the same callback delivered twice signs nobody in the second time") {
    rig().flatMap { (useCase, port, _, _) =>
      for {
        started <- useCase.start()
        state = started.toOption.map(_.state).getOrElse(fail("start refused"))
        first <- useCase.complete("the-code", state)
        second <- useCase.complete("the-code", state)
        exchanged <- port.completions.get
      } yield {
        assertEquals(first.toOption.map(_.name.value), Some("ada@example.com"))
        assertEquals(second.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
        assertEquals(exchanged.size, 1, "the replayed callback was exchanged a second time")
      }
    }
  }

  test("the state handed to the provider is the one the token store minted, and it is remembered") {
    rig().flatMap { (useCase, port, pending, _) =>
      for {
        started <- useCase.start()
        issued <- port.starts.get
        redirect = started.toOption.getOrElse(fail("start refused"))
        // What was remembered against the state is what the adapter chose, not a placeholder.
        remembered <- pending.redeem(redirect.state, IdentityFixtures.Now)
      } yield {
        assertEquals(issued, List(redirect.state.value))
        assert(redirect.authorizationUrl.contains(redirect.state.value), redirect.authorizationUrl)
        assertEquals(remembered, Some(waiting))
      }
    }
  }

  test("neither half of the provider flow works when kui.auth.type is not oidc") {
    // W11-A1 mutations I14 and I15, both green before this case. A provider sign-in that still worked in a
    // deployment configured for `form` — or for `disabled` — is a second way in that nobody configured, and
    // it is the same rule `LoginUseCase` states for passwords and has asserted.
    forEachRow(List(AuthMode.Form, AuthMode.Disabled)) { mode =>
      rig(IdentityConfig(mode, None, RbacPolicy.Disabled)).flatMap { (useCase, port, _, _) =>
        for {
          start <- useCase.start()
          complete <- useCase.complete("the-code", Secret("any-state"))
          asked <- port.starts.get
          exchanged <- port.completions.get
        } yield {
          assertEquals(start.left.toOption.map(_.code), Some(ErrorCode.Unsupported), mode.wire)
          assertEquals(complete.left.toOption.map(_.code), Some(ErrorCode.Unsupported), mode.wire)
          assert(start.left.toOption.exists(_.message.contains(mode.wire)), start.toString)
          assertEquals(asked, Nil, s"the provider was asked to start a sign-in in $mode mode")
          assertEquals(exchanged, Nil, s"a code was exchanged in $mode mode")
        }
      }
    }
  }

  test("a provider's group matches a role written against `group` and one written against `role`") {
    // W11-A1 mutation I16: dropping `SubjectKind.Role -> identity.groups` was green. It is the line that
    // lets one role file describe a deployment whose provider emits `groups` and one whose reference
    // product spells the same list `role` — and losing it silently grants nobody anything, which reads in
    // the interface as "your permissions are gone" rather than as a configuration error.
    def roleOver(kind: SubjectKind): Role =
      Role(
        name = RoleName.unsafe(s"operators-by-${kind.toString.toLowerCase}"),
        clusters = Set(kui.kernel.ClusterId.unsafe("local")),
        subjects = List(Subject(Provider.Oauth, kind, "platform", isRegex = false)),
        permissions = List(RbacPolicy.allPermission(Resource.Topic, Some(ResourcePattern.Everything)))
      )

    val policy = RbacPolicy(List(roleOver(SubjectKind.Group), roleOver(SubjectKind.Role)), None)

    rig(oidcConfig(policy)).flatMap { (useCase, _, _, _) =>
      for {
        started <- useCase.start()
        state = started.toOption.map(_.state).getOrElse(fail("start refused"))
        result <- useCase.complete("the-code", state)
      } yield {
        val principal = result.toOption.getOrElse(fail(result.toString))
        assertEquals(
          principal.roles.map(_.value),
          Set("operators-by-group", "operators-by-role"),
          "a provider group no longer reaches a role file written against `role`"
        )
      }
    }
  }

  test("a provider that refuses the exchange is reported as its own failure, not as a bad state") {
    val failing = new OidcProviderPort[IO] {
      def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
        IO.pure(Right(("https://accounts.example.com/authorize", waiting)))

      def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
        IO.pure(Left(ApplicationError.Invalid("the provider said no", Nil)))
    }

    for {
      tokens <- SingleUseTokens.make[IO, PendingLogin]()
      audit <- RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      useCase = new OidcLoginUseCase[IO](oidcConfig(), failing, tokens, audit, logger)
      started <- useCase.start()
      state = started.toOption.map(_.state).getOrElse(fail("start refused"))
      result <- useCase.complete("the-code", state)
      recorded <- audit.entries.get
    } yield {
      assertEquals(result.left.toOption.map(_.message), Some("the provider said no"))
      assertEquals(recorded.size, 1)
    }
  }

  test("OidcRedirect and PendingLogin redact CSRF state, nonce, and PKCE verifier in toString") {
    val redirect = OidcRedirect(
      "https://accounts.example.com/authorize?state=secret-csrf-state&nonce=secret-nonce-value",
      Secret("secret-csrf-state")
    )
    val pendingLogin = PendingLogin("secret-nonce-value", Secret("secret-pkce-verifier"))

    assertEquals(redirect.toString, "OidcRedirect(***,***)")
    assert(!redirect.toString.contains("secret-csrf-state"), redirect.toString)
    assert(!redirect.toString.contains("secret-nonce-value"), redirect.toString)

    assertEquals(pendingLogin.toString, "PendingLogin(***,***)")
    assert(!pendingLogin.toString.contains("secret-nonce-value"), pendingLogin.toString)
    assert(!pendingLogin.toString.contains("secret-pkce-verifier"), pendingLogin.toString)
  }

  test("a failing audit sink does not turn OIDC success, provider failure, or bad-state refusal into a 500") {
    val brokenAudit = new AuthAuditSink[IO] {
      def record(entry: AuthenticationRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException("audit sink unavailable"))
    }
    val failingProvider = new OidcProviderPort[IO] {
      def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
        IO.pure(Right(("https://accounts.example.com/authorize", waiting)))
      def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
        IO.pure(Left(ApplicationError.Invalid("provider rejected code", Nil)))
    }

    for {
      port <- provider
      tokens <- SingleUseTokens.make[IO, PendingLogin]()
      logger <- FakeStructuredLogger[IO]
      useCase = new OidcLoginUseCase[IO](oidcConfig(), port, tokens, brokenAudit, logger)
      badState <- useCase.complete("code", Secret("unknown-state"))
      started <- useCase.start()
      state = started.toOption.map(_.state).getOrElse(fail("start refused"))
      succeeded <- useCase.complete("good-code", state)

      tokens2 <- SingleUseTokens.make[IO, PendingLogin]()
      failingUseCase = new OidcLoginUseCase[IO](oidcConfig(), failingProvider, tokens2, brokenAudit, logger)
      started2 <- failingUseCase.start()
      state2 = started2.toOption.map(_.state).getOrElse(fail("start refused"))
      providerFailed <- failingUseCase.complete("bad-code", state2)
    } yield {
      assertEquals(badState, Left(OidcLoginUseCase.Refusal))
      assertEquals(succeeded.toOption.map(_.name.value), Some("ada@example.com"))
      assertEquals(providerFailed.left.toOption.map(_.message), Some("provider rejected code"))
    }
  }

  test("a failing logger on invalid OIDC state still writes the audit record and returns the typed refusal") {
    for {
      port <- provider
      tokens <- SingleUseTokens.make[IO, PendingLogin]()
      audit <- RecordingAudit.make
      failingLogger = new FailingStructuredLogger[IO](new RuntimeException("log appender broken"))
      useCase = new OidcLoginUseCase[IO](oidcConfig(), port, tokens, audit, failingLogger)
      result <- useCase.complete("forged-code", Secret("unissued-state"))
      entries <- audit.entries.get
    } yield {
      assertEquals(result, Left(OidcLoginUseCase.Refusal))
      assertEquals(entries.map(_.event), List(AuthenticationEvent.OidcCallback))
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("a cancellation requested while recording an OIDC callback audit entry still completes the write") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        auditCanceled <- Ref.of[IO, Boolean](false)
        records <- Ref.of[IO, List[AuthenticationRecord]](Nil)
        port <- provider
        tokens <- SingleUseTokens.make[IO, PendingLogin]()
        logger <- FakeStructuredLogger[IO]
        blockingAudit = new AuthAuditSink[IO] {
          def record(entry: AuthenticationRecord): IO[Unit] =
            (auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry))
              .onCancel(auditCanceled.set(true))
        }
        useCase = new OidcLoginUseCase[IO](oidcConfig(), port, tokens, blockingAudit, logger)
        started <- useCase.start()
        state = started.toOption.map(_.state).getOrElse(fail("start refused"))
        running <- useCase.complete("good-code", state).start
        _ <- auditStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        wasCanceled <- auditCanceled.get
        entries <- records.get
      } yield {
        assertEquals(wasCanceled, false, "OIDC audit write must be uncancelable")
        assertEquals(entries.map(_.event), List(AuthenticationEvent.OidcCallback))
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Succeeded))
      }
    }
  }

  test("a blank authorization code is refused before calling the provider and consumes the issued state") {
    forEachRow(List("", "   ", "\t\n")) { blankCode =>
      rig().flatMap { (useCase, port, _, audit) =>
        for {
          started <- useCase.start()
          state = started.toOption.map(_.state).getOrElse(fail("start refused"))
          refused <- useCase.complete(blankCode, state)
          replay <- useCase.complete("valid-code", state)
          exchanged <- port.completions.get
          recorded <- audit.entries.get
        } yield {
          assertEquals(refused, Left(OidcLoginUseCase.Refusal), clue = s"blank code '$blankCode'")
          assertEquals(replay, Left(OidcLoginUseCase.Refusal), clue = "consumed state must not be reusable")
          assertEquals(exchanged, Nil, clue = "blank code must never reach provider.complete")
          assertEquals(
            recorded.map(r => (r.event, r.outcome)),
            List(
              (AuthenticationEvent.OidcCallback, MutationOutcome.Refused),
              (AuthenticationEvent.OidcCallback, MutationOutcome.Refused)
            )
          )
        }
      }
    }
  }

  test("an in-flight cancellation during OIDC code exchange cancels cleanly and records Unknown") {
    TestControl.executeEmbed {
      for {
        exchangeStarted <- Deferred[IO, Unit]
        tokens <- SingleUseTokens.make[IO, PendingLogin]()
        audit <- RecordingAudit.make
        logger <- FakeStructuredLogger[IO]
        blockingProvider = new OidcProviderPort[IO] {
          def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
            IO.pure(Right(("https://accounts.example.com/authorize?state=" + state, waiting)))
          def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
            exchangeStarted.complete(()) >> IO.never
        }
        useCase = new OidcLoginUseCase[IO](oidcConfig(), blockingProvider, tokens, audit, logger)
        started <- useCase.start()
        state = started.toOption.map(_.state).getOrElse(fail("start refused"))
        running <- useCase.complete("the-code", state).start
        _ <- exchangeStarted.get
        _ <- running.cancel
        outcome <- running.join
        entries <- audit.entries.get
      } yield {
        assert(outcome.isCanceled, s"expected canceled fiber, got $outcome")
        assertEquals(
          entries.map(e => (e.event, e.subject, e.outcome)),
          List((AuthenticationEvent.OidcCallback, "unknown", MutationOutcome.Unknown))
        )
      }
    }
  }

  test("a cancellation requested during state redemption still audits the consumed state") {
    TestControl.executeEmbed {
      for {
        redeemStarted <- Deferred[IO, Unit]
        releaseRedeem <- Deferred[IO, Unit]
        providerCalls <- Ref.of[IO, Int](0)
        backing <- SingleUseTokens.make[IO, PendingLogin]()
        gatedTokens = new SingleUseTokens[IO, PendingLogin] {
          def issue(payload: PendingLogin, now: java.time.Instant): IO[Secret[String]] =
            backing.issue(payload, now)
          def mint: IO[Secret[String]] = backing.mint
          def remember(token: Secret[String], payload: PendingLogin, now: java.time.Instant): IO[Unit] =
            backing.remember(token, payload, now)
          def redeem(token: Secret[String], now: java.time.Instant): IO[Option[PendingLogin]] =
            redeemStarted.complete(()) >> releaseRedeem.get >> backing.redeem(token, now)
        }
        countingProvider = new OidcProviderPort[IO] {
          def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
            IO.pure(Right(("https://accounts.example.com/authorize?state=" + state, waiting)))
          def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
            providerCalls.update(_ + 1).as(Right(ada))
        }
        audit <- RecordingAudit.make
        logger <- FakeStructuredLogger[IO]
        useCase = new OidcLoginUseCase[IO](oidcConfig(), countingProvider, gatedTokens, audit, logger)
        started <- useCase.start()
        state = started.toOption.map(_.state).getOrElse(fail("start refused"))
        running <- useCase.complete("the-code", state).start
        _ <- redeemStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseRedeem.complete(())
        _ <- cancelling.joinWithNever
        outcome <- running.join
        calls <- providerCalls.get
        entries <- audit.entries.get
        replay <- backing.redeem(state, IdentityFixtures.Now)
      } yield {
        assert(outcome.isCanceled, s"expected canceled fiber, got $outcome")
        assertEquals(calls, 0, "provider.complete must not run when canceled before poll")
        assertEquals(replay, None, "state was consumed before cancellation")
        assertEquals(
          entries.map(e => (e.event, e.subject, e.outcome)),
          List((AuthenticationEvent.OidcCallback, "unknown", MutationOutcome.Unknown))
        )
      }
    }
  }

  test(
    "unhandled async and synchronous errors from provider.complete record Failed and preserve throwable identity"
  ) {
    val asyncBoom = new IllegalStateException("async token exchange crash")
    val syncBoom = new IllegalArgumentException("sync token exchange crash")
    val brokenAudit = new AuthAuditSink[IO] {
      def record(entry: AuthenticationRecord): IO[Unit] =
        IO.raiseError(new RuntimeException("audit sink down"))
    }

    def checkCase(label: String, boom: Throwable, failSync: Boolean): IO[Unit] = {
      val explodingProvider = new OidcProviderPort[IO] {
        def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
          IO.pure(Right(("https://accounts.example.com/authorize?state=" + state, waiting)))
        def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
          if failSync then throw boom else IO.raiseError(boom)
      }

      for {
        tokens <- SingleUseTokens.make[IO, PendingLogin]()
        audit <- RecordingAudit.make
        logger <- FakeStructuredLogger[IO]
        useCase = new OidcLoginUseCase[IO](oidcConfig(), explodingProvider, tokens, audit, logger)
        started <- useCase.start()
        state = started.toOption.map(_.state).getOrElse(fail("start refused"))
        raised <- useCase.complete("the-code", state).attempt
        entries <- audit.entries.get

        tokens2 <- SingleUseTokens.make[IO, PendingLogin]()
        brokenSinkUseCase = new OidcLoginUseCase[IO](
          oidcConfig(),
          explodingProvider,
          tokens2,
          brokenAudit,
          logger
        )
        started2 <- brokenSinkUseCase.start()
        state2 = started2.toOption.map(_.state).getOrElse(fail("start refused"))
        raisedWithBrokenSink <- brokenSinkUseCase.complete("the-code", state2).attempt
      } yield {
        assert(raised.left.exists(_ eq boom), s"$label: expected original throwable $boom, got $raised")
        assert(
          raisedWithBrokenSink.left.exists(_ eq boom),
          s"$label: audit sink error masked primary throwable: $raisedWithBrokenSink"
        )
        assertEquals(
          entries.map(e => (e.event, e.subject, e.outcome)),
          List((AuthenticationEvent.OidcCallback, "unknown", MutationOutcome.Failed)),
          clue = label
        )
      }
    }

    checkCase("async", asyncBoom, failSync = false) >>
      checkCase("sync", syncBoom, failSync = true)
  }

  /** Runs an assertion over every row of a table, in order, so a failure names the row that failed. */
  private def forEachRow[A](values: List[A])(check: A => IO[Unit]): IO[Unit] =
    values.foldLeft(IO.unit)((acc, value) => acc.flatMap(_ => check(value)))
}
