package kui.schema.infrastructure

import cats.effect.{IO, Ref}
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.model.StatusCode

import kui.config.SafeUrl
import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, Subject}
import kui.schema.application.*
import kui.schema.domain.{CompatibilityLevel, ProposedSchema, SchemaRegistryPort, VersionSelector}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationOutcome, MutationRecord}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class CompatibilityWriteBoundarySuite extends KuiIOSuite {
  test("registry PUT 404 fails the service mutation and is audited as failed") {
    val cluster = ClusterId.unsafe("prod")
    val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.pure(ResponseStub.adjust("", StatusCode.NotFound): sttp.client4.Response[StubBody])
      )
    val http =
      new RegistryHttp[IO](backend, SafeUrl.unsafe("http://registry:8081"), RegistryCredentials.anonymous[IO])
    val registries = new ClusterRegistries[IO] {
      private val view = RegistryProfile(cluster, "Prod", hasRegistry = true, readOnly = false)
      def all = IO.pure(List(view))
      def profile(id: ClusterId) = IO.pure(Some(view))
      def registry(id: ClusterId) = IO.pure(Some(http))
    }
    for {
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      logger <- FakeStructuredLogger[IO]
      audit = new AuditSink[IO] {
        def record(entry: MutationRecord) = records.update(_ :+ entry)
      }
      service = SetCompatibilityUseCase.make[IO](registries, audit, logger)
      global <- service.setGlobal(Principal.Anonymous, cluster, CompatibilityLevel.Full)
      subject <- service.setForSubject(
        Principal.Anonymous,
        cluster,
        Subject.unsafe("orders"),
        CompatibilityLevel.Full
      )
      written <- records.get
    } yield {
      assert(global.isLeft, clue = global)
      assert(subject.isLeft, clue = subject)
      assertEquals(written.map(_.outcome), List(MutationOutcome.Failed, MutationOutcome.Failed))
    }
  }

  test(
    "uncaught registry exception and audit-sink messages never leak into compatibility audit records or logs"
  ) {
    val cluster = ClusterId.unsafe("prod")
    val opCanary = "https://user:registry-op-secret@schema-internal:8081"
    val sinkCanary = "https://user:registry-sink-secret@audit-internal"

    val explodingPort: SchemaRegistryPort[IO] = new SchemaRegistryPort[IO] {
      def subjects = IO.pure(Right(Nil))
      def summary(subject: Subject) = IO.pure(Right(None))
      def versions(subject: Subject) = IO.pure(Right(None))
      def schema(subject: Subject, version: VersionSelector) = IO.pure(Right(None))
      def globalCompatibility = IO.pure(Right(CompatibilityLevel.Backward))
      def subjectCompatibility(subject: Subject) = IO.pure(Right(None))
      def register(subject: Subject, proposed: ProposedSchema) =
        IO.raiseError(new RuntimeException(opCanary))
      def setGlobalCompatibility(level: CompatibilityLevel) =
        IO.raiseError(new RuntimeException(opCanary))
      def setSubjectCompatibility(subject: Subject, level: CompatibilityLevel) =
        IO.raiseError(new RuntimeException(opCanary))
      def checkCompatibility(subject: Subject, version: VersionSelector, proposed: ProposedSchema) =
        IO.pure(Right(None))
    }

    val okPort: SchemaRegistryPort[IO] = new SchemaRegistryPort[IO] {
      def subjects = IO.pure(Right(Nil))
      def summary(subject: Subject) = IO.pure(Right(None))
      def versions(subject: Subject) = IO.pure(Right(None))
      def schema(subject: Subject, version: VersionSelector) = IO.pure(Right(None))
      def globalCompatibility = IO.pure(Right(CompatibilityLevel.Backward))
      def subjectCompatibility(subject: Subject) = IO.pure(Right(None))
      def register(subject: Subject, proposed: ProposedSchema) =
        IO.raiseError(new RuntimeException("unused"))
      def setGlobalCompatibility(level: CompatibilityLevel) = IO.pure(Right(()))
      def setSubjectCompatibility(subject: Subject, level: CompatibilityLevel) = IO.pure(Right(()))
      def checkCompatibility(subject: Subject, version: VersionSelector, proposed: ProposedSchema) =
        IO.pure(Right(None))
    }

    def registriesFor(port: SchemaRegistryPort[IO]): ClusterRegistries[IO] = new ClusterRegistries[IO] {
      private val view = RegistryProfile(cluster, "Prod", hasRegistry = true, readOnly = false)
      def all = IO.pure(List(view))
      def profile(id: ClusterId) = IO.pure(Some(view))
      def registry(id: ClusterId) = IO.pure(Some(port))
    }

    for {
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      logger <- FakeStructuredLogger[IO]
      audit = new AuditSink[IO] {
        def record(entry: MutationRecord) = records.update(_ :+ entry)
      }
      failingAudit = new AuditSink[IO] {
        def record(entry: MutationRecord) = IO.raiseError(new IllegalStateException(sinkCanary))
      }
      service = SetCompatibilityUseCase.make[IO](registriesFor(explodingPort), audit, logger)
      thrown <- service.setGlobal(Principal.Anonymous, cluster, CompatibilityLevel.Full).attempt
      written <- records.get
      sinkService = SetCompatibilityUseCase.make[IO](registriesFor(okPort), failingAudit, logger)
      _ <- sinkService.setGlobal(Principal.Anonymous, cluster, CompatibilityLevel.Full)
      logs <- logger.entries
    } yield {
      assert(thrown.isLeft)
      assertEquals(written.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(written.head.detail.get("reason"), Some(s"${ErrorCode.Internal.wire}: RuntimeException"))
      assert(!written.head.detail.values.exists(_.contains(opCanary)), written.head.detail.toString)
      val renderedLogs = logs.map(_.message).mkString("\n")
      assert(renderedLogs.contains("IllegalStateException"), renderedLogs)
      assert(!renderedLogs.contains(sinkCanary), renderedLogs)
    }
  }
}
