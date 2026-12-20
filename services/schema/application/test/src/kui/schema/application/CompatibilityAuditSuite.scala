package kui.schema.application

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import munit.CatsEffectSuite

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Subject}
import kui.schema.domain.*
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationOutcome, MutationRecord}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The compatibility write's finalization contract.
  *
  * Once the registry may have applied the new level, the audit record has to be written exactly once — a
  * cancellation requested while the sink is writing must neither drop the outcome's record nor add a second
  * `Unknown` one — and neither the sink nor its fallback logger may replace the use case's answer.
  */
final class CompatibilityAuditSuite extends CatsEffectSuite {

  private val Caller: Principal = Principal.Anonymous

  /** A port whose global-level write is `write`, delegating everything else to `underlying`. */
  final private class WritePort(underlying: SchemaRegistryPort[IO], write: IO[Either[KuiError, Unit]])
      extends SchemaRegistryPort[IO] {
    def subjects: IO[Either[KuiError, List[Subject]]] = underlying.subjects
    def summary(subject: Subject): IO[Either[KuiError, Option[SubjectSummary]]] = underlying.summary(subject)
    def versions(subject: Subject): IO[Either[KuiError, Option[List[SchemaVersion]]]] =
      underlying.versions(subject)
    def schema(subject: Subject, version: VersionSelector): IO[Either[KuiError, Option[RegisteredSchema]]] =
      underlying.schema(subject, version)
    def globalCompatibility: IO[Either[KuiError, CompatibilityLevel]] = underlying.globalCompatibility
    def subjectCompatibility(subject: Subject): IO[Either[KuiError, Option[CompatibilityLevel]]] =
      underlying.subjectCompatibility(subject)
    def register(subject: Subject, proposed: ProposedSchema): IO[Either[KuiError, RegisteredVersion]] =
      underlying.register(subject, proposed)
    def setGlobalCompatibility(level: CompatibilityLevel): IO[Either[KuiError, Unit]] = write
    def setSubjectCompatibility(subject: Subject, level: CompatibilityLevel): IO[Either[KuiError, Unit]] =
      underlying.setSubjectCompatibility(subject, level)
    def checkCompatibility(
        subject: Subject,
        version: VersionSelector,
        proposed: ProposedSchema
    ): IO[Either[KuiError, Option[CompatibilityVerdict]]] =
      underlying.checkCompatibility(subject, version, proposed)
  }

  private def registriesWith(port: SchemaRegistryPort[IO]): ClusterRegistries[IO] =
    new FakeRegistries(
      SchemaRig.profiles,
      Map[ClusterId, SchemaRegistryPort[IO]](SchemaRig.WithRegistry -> port)
    )

  test("a cancellation requested while the success record is written still records Succeeded once") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        blocking = new AuditSink[IO] {
          def record(entry: MutationRecord): IO[Unit] =
            auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry)
        }
        registry <- SchemaRig.registry()
        logger <- FakeStructuredLogger[IO]
        useCase = SetCompatibilityUseCase.make[IO](SchemaRig.registries(registry), blocking, logger)
        running <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full).start
        _ <- auditStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        written <- records.get
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("a cancelled registry write is recorded once as Unknown") {
    for {
      started <- Deferred[IO, Unit]
      registry <- SchemaRig.registry()
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      port = new WritePort(registry, started.complete(()) >> IO.never[Either[KuiError, Unit]])
      useCase = SetCompatibilityUseCase.make[IO](registriesWith(port), audit, logger)
      running <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full).start
      _ <- started.get
      _ <- running.cancel
      written <- audit.records.get
    } yield {
      assertEquals(written.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(
        written.flatMap(_.detail.get("reason")),
        List("the operation was cancelled after the request was sent")
      )
    }
  }

  test("a raised registry write is recorded once as Failed and the original throwable is re-raised") {
    val failure = new IllegalStateException("registry-password=hunter2")
    for {
      registry <- SchemaRig.registry()
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      useCase = SetCompatibilityUseCase
        .make[IO](registriesWith(new WritePort(registry, IO.raiseError(failure))), audit, logger)
      raised <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full).attempt
      written <- audit.records.get
    } yield {
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
      assertEquals(written.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(
        written.flatMap(_.detail.get("reason")),
        List(s"${ErrorCode.Internal.wire}: IllegalStateException")
      )
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the use case's own result") {
    val broken = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("disk full"))
    }
    val logger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    val failure = new RuntimeException("the registry client raised")

    for {
      registry <- SchemaRig.registry()
      succeeded <- SetCompatibilityUseCase
        .make[IO](SchemaRig.registries(registry), broken, logger)
        .setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full)
      raised <- SetCompatibilityUseCase
        .make[IO](registriesWith(new WritePort(registry, IO.raiseError(failure))), broken, logger)
        .setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full)
        .attempt
    } yield {
      assertEquals(succeeded, Right(CompatibilityLevel.Full))
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
    }
  }

  test("a registry timeout is audited as Unknown rather than Failed") {
    val timeout = InfrastructureError.Timeout("schema-registry", 5000L)
    for {
      registry <- SchemaRig.registry(globalLevel = CompatibilityLevel.Backward)
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      port = new WritePort(registry, IO.pure(Left(timeout)))
      useCase = SetCompatibilityUseCase.make[IO](registriesWith(port), audit, logger)
      result <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full)
      written <- audit.records.get
    } yield {
      assertEquals(result, Left(timeout))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(written.flatMap(_.before), List("BACKWARD"))
      assert(written.flatMap(_.detail.get("reason")).exists(_.startsWith(ErrorCode.Timeout.wire)))
    }
  }

  test("a 4xx registry refusal is audited as Refused rather than Failed") {
    val invalid = ApplicationError.Invalid("unsupported compatibility level", Nil)
    for {
      registry <- SchemaRig.registry(globalLevel = CompatibilityLevel.Full)
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      port = new WritePort(registry, IO.pure(Left(invalid)))
      useCase = SetCompatibilityUseCase.make[IO](registriesWith(port), audit, logger)
      result <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.None)
      written <- audit.records.get
    } yield {
      assertEquals(result, Left(invalid))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(written.flatMap(_.before), List("FULL"))
    }
  }

  test("read-only refusal delegates to MutationAuditPolicy.readOnlyRefusal") {
    for {
      registry <- SchemaRig.registry()
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      useCase = SetCompatibilityUseCase.make[IO](SchemaRig.registries(registry), audit, logger)
      result <- useCase.setGlobal(Caller, SchemaRig.ReadOnly, CompatibilityLevel.Full)
    } yield assertEquals(
      result,
      Left(MutationAuditPolicy.readOnlyRefusal("Read only", "schema.compatibility.global.set"))
    )
  }

  test("a failing pre-audit logger on read-only refusal still returns KUI-READ-ONLY and audits Refused") {
    for {
      registry <- SchemaRig.registry()
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      useCase = SetCompatibilityUseCase.make[IO](SchemaRig.registries(registry), audit, logger)
      result <- useCase.setGlobal(Caller, SchemaRig.ReadOnly, CompatibilityLevel.Full)
      written <- audit.records.get
    } yield {
      assertEquals(
        result,
        Left(MutationAuditPolicy.readOnlyRefusal("Read only", "schema.compatibility.global.set"))
      )
      assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("an unknown cluster is audited as Refused rather than Failed") {
    for {
      registry <- SchemaRig.registry()
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      useCase = SetCompatibilityUseCase.make[IO](SchemaRig.registries(registry), audit, logger)
      result <- useCase.setGlobal(Caller, SchemaRig.Unknown, CompatibilityLevel.Full)
      written <- audit.records.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("pre-dispatch cancellation during profile lookup does not audit Unknown") {
    for {
      entered <- Deferred[IO, Unit]
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      blocking = new ClusterRegistries[IO] {
        def all: IO[List[RegistryProfile]] = IO.pure(SchemaRig.profiles)
        def profile(cluster: ClusterId): IO[Option[RegistryProfile]] = entered.complete(()) >> IO.never
        def registry(cluster: ClusterId): IO[Option[SchemaRegistryPort[IO]]] = IO.pure(None)
      }
      fiber <- SetCompatibilityUseCase
        .make[IO](blocking, audit, logger)
        .setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full)
        .start
      _ <- entered.get
      _ <- fiber.cancel
      written <- audit.records.get
    } yield assertEquals(written, Nil)
  }

  test("pre-dispatch cancellation during globalCompatibility read does not audit Unknown") {
    for {
      entered <- Deferred[IO, Unit]
      registry <- SchemaRig.registry(globalLevel = CompatibilityLevel.Backward)
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      port = new SchemaRegistryPort[IO] {
        export registry.{
          subjects,
          summary,
          versions,
          schema,
          subjectCompatibility,
          register,
          setGlobalCompatibility,
          setSubjectCompatibility,
          checkCompatibility
        }
        def globalCompatibility: IO[Either[KuiError, CompatibilityLevel]] =
          entered.complete(()) >> IO.never
      }
      useCase = SetCompatibilityUseCase.make[IO](registriesWith(port), audit, logger)
      fiber <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full).start
      _ <- entered.get
      _ <- fiber.cancel
      written <- audit.records.get
      writes <- registry.writes.get
    } yield {
      assertEquals(written, Nil)
      assertEquals(writes, Nil)
    }
  }

  test("pre-dispatch cancellation during subjectCompatibility read does not audit Unknown") {
    val subject = Subject.unsafe("orders-value")
    for {
      entered <- Deferred[IO, Unit]
      registry <- SchemaRig.registry(globalLevel = CompatibilityLevel.Backward)
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      port = new SchemaRegistryPort[IO] {
        export registry.{
          subjects,
          summary,
          versions,
          schema,
          globalCompatibility,
          register,
          setGlobalCompatibility,
          setSubjectCompatibility,
          checkCompatibility
        }
        def subjectCompatibility(target: Subject): IO[Either[KuiError, Option[CompatibilityLevel]]] =
          entered.complete(()) >> IO.never
      }
      useCase = SetCompatibilityUseCase.make[IO](registriesWith(port), audit, logger)
      fiber <- useCase.setForSubject(Caller, SchemaRig.WithRegistry, subject, CompatibilityLevel.Full).start
      _ <- entered.get
      _ <- fiber.cancel
      written <- audit.records.get
      writes <- registry.writes.get
    } yield {
      assertEquals(written, Nil)
      assertEquals(writes, Nil)
    }
  }

  test("post-dispatch cancellation preserves the observed before value in the Unknown audit record") {
    val subject = Subject.unsafe("orders-value")
    for {
      globalStarted <- Deferred[IO, Unit]
      subjectStarted <- Deferred[IO, Unit]
      registry <- SchemaRig.registry(globalLevel = CompatibilityLevel.Backward)
      audit <- Ref.of[IO, List[MutationRecord]](Nil).map(new RecordingAudit(_))
      logger <- FakeStructuredLogger[IO]
      port = new SchemaRegistryPort[IO] {
        export registry.{
          subjects,
          summary,
          versions,
          schema,
          globalCompatibility,
          subjectCompatibility,
          register,
          checkCompatibility
        }
        def setGlobalCompatibility(level: CompatibilityLevel): IO[Either[KuiError, Unit]] =
          globalStarted.complete(()) >> IO.never
        def setSubjectCompatibility(
            target: Subject,
            level: CompatibilityLevel
        ): IO[Either[KuiError, Unit]] =
          subjectStarted.complete(()) >> IO.never
      }
      useCase = SetCompatibilityUseCase.make[IO](registriesWith(port), audit, logger)
      globalFiber <- useCase.setGlobal(Caller, SchemaRig.WithRegistry, CompatibilityLevel.Full).start
      _ <- globalStarted.get
      _ <- globalFiber.cancel
      subjectFiber <- useCase
        .setForSubject(Caller, SchemaRig.WithRegistry, subject, CompatibilityLevel.None)
        .start
      _ <- subjectStarted.get
      _ <- subjectFiber.cancel
      written <- audit.records.get
    } yield {
      assertEquals(written.map(_.outcome), List(MutationOutcome.Unknown, MutationOutcome.Unknown))
      assertEquals(
        written.map(_.before),
        List(Some("BACKWARD"), Some("inherited from the global level"))
      )
      assertEquals(written.map(_.after), List(Some("FULL"), Some("NONE")))
    }
  }
}
