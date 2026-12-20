package kui.schema.application

import scala.concurrent.duration.DurationInt

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{Subject, UserName}
import kui.schema.domain.*
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationOutcome, MutationRecord}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

final class SchemaRegistrationAuditSuite extends KuiIOSuite {
  private val subject = Subject.unsafe("orders-value")
  private val proposed = ProposedSchema(SchemaFormat.Avro, "\"string\"", Nil)

  private def rig(work: Option[IO[Either[KuiError, RegisteredVersion]]] = None) =
    for {
      base <- SchemaRig.registry()
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      logger <- SchemaRig.logger
      port = new SchemaRegistryPort[IO] {
        export base.{
          subjects,
          summary,
          versions,
          schema,
          globalCompatibility,
          subjectCompatibility,
          setGlobalCompatibility,
          setSubjectCompatibility,
          checkCompatibility
        }
        def register(subject: Subject, proposed: ProposedSchema) =
          work.getOrElse(base.register(subject, proposed))
      }
      registries = new FakeRegistries(SchemaRig.profiles, Map(SchemaRig.WithRegistry -> port))
      useCase = RegisterSchemaUseCase.make[IO](registries, new RecordingAudit(records), logger)
    } yield (useCase, records)

  test("successful registration records structured identity and result, never schema text") {
    rig().flatMap { case (useCase, records) =>
      for {
        result <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
        written <- records.get
      } yield {
        assert(result.isRight)
        assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
        assertEquals(written.map(_.kind.operation), List(RegisterSchemaUseCase.Operation))
        assertEquals(written.map(_.resource), List(subject.value))
        assertEquals(written.map(_.principal), List(Principal.Anonymous))
        assert(written.head.after.exists(_.contains(SchemaRig.RegisteredId.toString)))
        assert(!written.head.toString.contains(proposed.definition))
      }
    }
  }

  test("read-only and validation refusals each record once") {
    rig().flatMap { case (useCase, records) =>
      for {
        _ <- useCase.register(Principal.Anonymous, SchemaRig.ReadOnly, subject, proposed)
        _ <- useCase.register(
          Principal.Anonymous,
          SchemaRig.WithRegistry,
          subject,
          proposed.copy(definition = "")
        )
        written <- records.get
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Refused, MutationOutcome.Refused))
    }
  }

  test("a typed upstream rejection is audited as failed") {
    rig(Some(IO.pure(Left(SchemaRig.unreachable)))).flatMap { case (useCase, records) =>
      for {
        result <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
        written <- records.get
      } yield {
        assertEquals(result, Left(SchemaRig.unreachable))
        assertEquals(written.map(_.outcome), List(MutationOutcome.Failed))
      }
    }
  }

  test("a raised registration failure is audited once with sanitized class name and preserved") {
    val secretCanary = "https://user:reg-secret@registry-internal:8081"
    val failure = new IllegalStateException(secretCanary)
    rig(Some(IO.raiseError(failure))).flatMap { case (useCase, records) =>
      for {
        result <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed).attempt
        written <- records.get
      } yield {
        assert(result.left.exists(_ eq failure))
        assertEquals(written.map(_.outcome), List(MutationOutcome.Failed))
        assertEquals(
          written.flatMap(_.detail.get("reason")),
          List(s"${ErrorCode.Internal.wire}: IllegalStateException")
        )
        assert(!written.toString.contains(secretCanary))
      }
    }
  }

  test("a registry timeout is audited as Unknown rather than Failed") {
    val timeout = InfrastructureError.Timeout("schema-registry", 5000L)
    rig(Some(IO.pure(Left(timeout)))).flatMap { case (useCase, records) =>
      for {
        result <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
        written <- records.get
      } yield {
        assertEquals(result, Left(timeout))
        assertEquals(written.map(_.outcome), List(MutationOutcome.Unknown))
        assertEquals(written.flatMap(_.detail.get("reason")), List(ErrorCode.Timeout.wire))
      }
    }
  }

  test("a failing audit sink logs the sanitized throwable class name without failing registration") {
    val sinkCanary = "https://user:audit-secret@sink-internal"
    val broken = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException(sinkCanary))
    }

    for {
      registry <- SchemaRig.registry()
      logger <- FakeStructuredLogger[IO]
      useCase = RegisterSchemaUseCase.make[IO](SchemaRig.registries(registry), broken, logger)
      result <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
      entries <- logger.entries
    } yield {
      assert(result.isRight)
      val errorLogs = entries.filter(_.level == "error").map(_.message)
      assert(errorLogs.exists(_.contains("IllegalStateException")), errorLogs.toString)
      assert(!errorLogs.exists(_.contains(sinkCanary)), errorLogs.toString)
    }
  }

  test("cancellation after dispatch is unknown, not success or failure") {
    for {
      entered <- Deferred[IO, Unit]
      setup <- rig(Some(entered.complete(()).flatMap(_ => IO.never)))
      (useCase, records) = setup
      fiber <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed).start
      _ <- entered.get
      _ <- fiber.cancel
      written <- records.get
    } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Unknown))
  }

  test("a failing structured logger cannot replace Right(RegisteredVersion) or mis-audit Succeeded") {
    for {
      registry <- SchemaRig.registry()
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("log backend down"))
      useCase = RegisterSchemaUseCase.make[IO](
        SchemaRig.registries(registry),
        new RecordingAudit(records),
        failingLogger
      )
      registered <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
      refused <- useCase.register(Principal.Anonymous, SchemaRig.ReadOnly, subject, proposed)
      written <- records.get
    } yield {
      assert(registered.isRight, clue = registered)
      assertEquals(
        refused,
        Left(MutationAuditPolicy.readOnlyRefusal("Read only", RegisterSchemaUseCase.Operation))
      )
      assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Refused))
    }
  }

  test("late cancellation during post-registration logging still audits Succeeded once") {
    TestControl.executeEmbed {
      for {
        logStarted <- Deferred[IO, Unit]
        releaseLog <- Deferred[IO, Unit]
        registry <- SchemaRig.registry()
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        baseLogger <- FakeStructuredLogger[IO]
        blockingLogger = new StructuredLogger[IO] {
          export baseLogger.{error, warn, debug, trace, info as baseInfo}
          def info(ctx: Map[String, String])(msg: => String): IO[Unit] =
            logStarted.complete(()) >> releaseLog.get >> baseInfo(ctx)(msg)
          def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] =
            baseInfo(ctx, t)(msg)
          def info(message: => String): IO[Unit] = baseInfo(message)
          def info(t: Throwable)(message: => String): IO[Unit] = baseInfo(t)(message)
        }
        useCase = RegisterSchemaUseCase.make[IO](
          SchemaRig.registries(registry),
          new RecordingAudit(records),
          blockingLogger
        )
        running <- useCase.register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed).start
        _ <- logStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseLog.complete(())
        _ <- cancelling.joinWithNever
        written <- records.get
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("pre-dispatch cancellation during cluster or registry lookup does not falsely audit Unknown") {
    for {
      profileEntered <- Deferred[IO, Unit]
      registryEntered <- Deferred[IO, Unit]
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      logger <- SchemaRig.logger
      blockingProfile = new ClusterRegistries[IO] {
        def all: IO[List[RegistryProfile]] = IO.pure(SchemaRig.profiles)
        def profile(id: kui.kernel.ClusterId): IO[Option[RegistryProfile]] =
          profileEntered.complete(()) >> IO.never
        def registry(id: kui.kernel.ClusterId): IO[Option[SchemaRegistryPort[IO]]] = IO.pure(None)
      }
      blockingRegistry = new ClusterRegistries[IO] {
        def all: IO[List[RegistryProfile]] = IO.pure(SchemaRig.profiles)
        def profile(id: kui.kernel.ClusterId): IO[Option[RegistryProfile]] =
          IO.pure(SchemaRig.profiles.find(_.cluster == id))
        def registry(id: kui.kernel.ClusterId): IO[Option[SchemaRegistryPort[IO]]] =
          registryEntered.complete(()) >> IO.never
      }
      audit = new RecordingAudit(records)
      profileFiber <- RegisterSchemaUseCase
        .make[IO](blockingProfile, audit, logger)
        .register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
        .start
      _ <- profileEntered.get
      _ <- profileFiber.cancel
      registryFiber <- RegisterSchemaUseCase
        .make[IO](blockingRegistry, audit, logger)
        .register(Principal.Anonymous, SchemaRig.WithRegistry, subject, proposed)
        .start
      _ <- registryEntered.get
      _ <- registryFiber.cancel
      written <- records.get
    } yield assertEquals(
      written,
      Nil,
      "pre-dispatch cancellation must never record Unknown claiming the registry may have applied the write"
    )
  }

  test("operational logs omit upstream rejection messages and sanitize subjects and principals") {
    val schemaSecretCanary = "SENSITIVE_SCHEMA_FIELD_CANARY"
    val rejection = ApplicationError.Invalid(
      s"incompatible schema quoting $schemaSecretCanary\r\nforged-line\u001b[31m",
      Nil
    )
    val nastySubject = Subject.unsafe("orders\r\nforged\u001b[31m\u2028value")
    val nastyPrincipal =
      Principal(UserName.unsafe("alice\nforged\u001b[2J\u2029"), Set.empty, PrincipalKind.Session)

    for {
      base <- SchemaRig.registry()
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      logger <- FakeStructuredLogger[IO]
      port = new SchemaRegistryPort[IO] {
        export base.{
          subjects,
          summary,
          versions,
          schema,
          globalCompatibility,
          subjectCompatibility,
          setGlobalCompatibility,
          setSubjectCompatibility,
          checkCompatibility
        }
        def register(subject: Subject, proposed: ProposedSchema) =
          IO.pure(Left(rejection))
      }
      registries = new FakeRegistries(SchemaRig.profiles, Map(SchemaRig.WithRegistry -> port))
      useCase = RegisterSchemaUseCase.make[IO](registries, new RecordingAudit(records), logger)
      result <- useCase.register(nastyPrincipal, SchemaRig.WithRegistry, nastySubject, proposed)
      readOnlyRes <- useCase.register(nastyPrincipal, SchemaRig.ReadOnly, nastySubject, proposed)
      entries <- logger.entries
      written <- records.get
    } yield {
      assertEquals(result, Left(rejection))
      assertEquals(readOnlyRes.left.map(_.code), Left(ErrorCode.ReadOnly))
      assert(entries.nonEmpty)
      entries.foreach { entry =>
        assert(!entry.message.contains(schemaSecretCanary), entry.message)
        assert(!entry.message.contains('\n') && !entry.message.contains('\r'), entry.message)
        assert(!entry.message.contains('\u001b') && !entry.message.contains('\u2028'), entry.message)
        entry.context.values.foreach { value =>
          assert(!value.contains('\n') && !value.contains('\r'), value)
          assert(!value.contains('\u001b') && !value.contains('\u2028') && !value.contains('\u2029'), value)
        }
      }
      assert(
        entries.exists(e =>
          e.level == "warn" && e.message == s"the registration was refused: ${ErrorCode.Validation.wire}"
        ),
        clue = entries.map(_.message)
      )
      // Audit record preserves the exact MutationRecord contract with CodeOnly detail.
      assertEquals(written.head.detail.get("reason"), Some(ErrorCode.Validation.wire))
      assertEquals(written.head.resource, nastySubject.value)
      assertEquals(written.head.principal, nastyPrincipal)
    }
  }
}
