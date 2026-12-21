package kui.cluster.application

import java.time.Instant

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.application.fakes.FakeClusterConfigStore
import kui.cluster.domain.*
import kui.kernel.ClusterId
import kui.kernel.cluster.{BootstrapServers, ClusterSecurity}
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, InfrastructureError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** Writing and removing clusters through `ClusterWriteUseCase`: create, update, delete, optimistic
  * concurrency conflicts, store outages, and the static-configuration delete guard.
  */
final class ClusterWriteUseCaseSuite extends KuiIOSuite {

  private val Prod: ClusterId = ClusterId.unsafe("prod")

  private val at: Instant = Instant.parse("2026-09-06T10:00:00Z")

  final private case class Rig(
      registry: ClusterRegistry[IO],
      store: FakeClusterConfigStore[IO],
      writes: ClusterWriteUseCase[IO],
      logger: FakeStructuredLogger[IO]
  )

  private def profile(
      id: String,
      version: ProfileVersion,
      origin: ProfileOrigin,
      name: Option[String] = None
  ): ClusterProfile =
    ClusterProfileFixtures.build(
      id = id,
      name = name.getOrElse(s"Cluster $id"),
      security = ClusterSecurity.Plaintext,
      version = version,
      origin = origin
    )

  private val clock: ClockPort[IO] = new ClockPort[IO] { def now: IO[Instant] = IO.pure(at) }

  private def rig(
      static: List[ClusterProfile],
      stored: List[ClusterProfile],
      bootstrapPolicy: BootstrapPolicy[IO] = BootstrapPolicy.allowAll[IO]
  ): Resource[IO, Rig] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      store <- Resource.eval(FakeClusterConfigStore.make[IO](stored))
      registry <- ClusterRegistry.make[IO](static, store, clock, logger)
    } yield Rig(
      registry,
      store,
      ClusterWriteUseCase.make[IO](registry, store, logger, bootstrapPolicy),
      logger
    )

  test("put creates a new cluster at ProfileVersion.Static and reloads the registry before returning") {
    val candidate = profile("prod", ProfileVersion.Static, ProfileOrigin.Stored, name = Some("Prod EU"))

    rig(static = Nil, stored = Nil).use { env =>
      for {
        _ <- env.logger.reset
        outcome <- env.writes.put(candidate, ProfileVersion.Static)
        resolved <- env.registry.resolve(Prod)
        entries <- env.logger.entries
      } yield {
        val written = outcome.fold(error => fail(s"expected create to succeed, got $error"), identity)
        assertEquals(written.version, ProfileVersion.unsafe(1L))
        assertEquals(written.origin, ProfileOrigin.Stored)
        assertEquals(written.displayName, "Prod EU")
        assertEquals(resolved, Right(written))

        val writeLogs = entries.filter(_.message == "a cluster was written")
        assertEquals(writeLogs.size, 1, entries.toString)
        assertEquals(writeLogs.head.level, "info")
        assertEquals(
          writeLogs.head.context,
          Map(
            "service.name" -> ClusterService.Id.value,
            "operation" -> ClusterWriteUseCase.Operation,
            "cluster.id" -> "prod",
            "version.from" -> "0",
            "version.to" -> "1"
          )
        )
      }
    }
  }

  test("put updates an existing cluster at its matching version and reloads the registry") {
    val existing = profile("prod", ProfileVersion.unsafe(1L), ProfileOrigin.Stored, name = Some("Prod v1"))
    val updated = profile("prod", ProfileVersion.unsafe(1L), ProfileOrigin.Stored, name = Some("Prod v2"))

    rig(static = Nil, stored = List(existing)).use { env =>
      for {
        _ <- env.logger.reset
        outcome <- env.writes.put(updated, ProfileVersion.unsafe(1L))
        resolved <- env.registry.resolve(Prod)
        entries <- env.logger.entries
      } yield {
        val written = outcome.fold(error => fail(s"expected update to succeed, got $error"), identity)
        assertEquals(written.version, ProfileVersion.unsafe(2L))
        assertEquals(written.origin, ProfileOrigin.Stored)
        assertEquals(written.displayName, "Prod v2")
        assertEquals(resolved, Right(written))

        val writeLogs = entries.filter(_.message == "a cluster was written")
        assertEquals(writeLogs.size, 1, entries.toString)
        assertEquals(writeLogs.head.context.get("version.from"), Some("1"))
        assertEquals(writeLogs.head.context.get("version.to"), Some("2"))
      }
    }
  }

  test("put propagates ConfigVersionConflict, logs a warning, and leaves the registry snapshot unchanged") {
    val existing = profile("prod", ProfileVersion.unsafe(2L), ProfileOrigin.Stored, name = Some("Prod v2"))
    val stale = profile("prod", ProfileVersion.unsafe(1L), ProfileOrigin.Stored, name = Some("Stale Edit"))

    rig(static = Nil, stored = List(existing)).use { env =>
      for {
        before <- env.registry.snapshot
        _ <- env.logger.reset
        outcome <- env.writes.put(stale, ProfileVersion.unsafe(1L))
        after <- env.registry.snapshot
        entries <- env.logger.entries
      } yield {
        assertEquals(outcome.left.map(_.code), Left(ErrorCode.ConfigVersionConflict))
        assertEquals(after, before)

        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, entries.toString)
        assert(warnings.head.message.contains("the cluster could not be written"), warnings.head.message)
        assertEquals(
          warnings.head.context,
          Map(
            "service.name" -> ClusterService.Id.value,
            "operation" -> ClusterWriteUseCase.Operation,
            "cluster.id" -> "prod"
          )
        )
      }
    }
  }

  test("put propagates store-unreachable errors, logs a warning, and leaves the registry unchanged") {
    val existing = profile("prod", ProfileVersion.unsafe(1L), ProfileOrigin.Stored)
    val edited = profile("prod", ProfileVersion.unsafe(1L), ProfileOrigin.Stored, name = Some("Edited"))

    rig(static = Nil, stored = List(existing)).use { env =>
      for {
        before <- env.registry.snapshot
        _ <- env.store.fail(InfrastructureError.Unreachable("kui-store", "TimeoutException"))
        _ <- env.logger.reset
        outcome <- env.writes.put(edited, ProfileVersion.unsafe(1L))
        after <- env.registry.snapshot
        entries <- env.logger.entries
      } yield {
        assertEquals(outcome.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
        assertEquals(after, before)

        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, entries.toString)
        assert(warnings.head.message.contains("the cluster could not be written"), warnings.head.message)
        assertEquals(warnings.head.context.get("cluster.id"), Some("prod"))
      }
    }
  }

  test("a cluster the configuration file declares is refused, and stays resolvable afterwards") {
    val declared = profile("prod", ProfileVersion.Static, ProfileOrigin.Static)

    rig(static = List(declared), stored = Nil).use { env =>
      for {
        outcome <- env.writes.delete(Prod, ProfileVersion.Static)
        still <- env.registry.resolve(Prod)
      } yield {
        assertEquals(outcome.left.map(_.code), Left(ErrorCode.InvalidState))
        // The message names the file the operator has to change, because a refusal that does not say
        // what would work is a refusal they will retry.
        assert(
          outcome.left.exists(_.message.contains("kui.clusters[]")),
          s"the refusal must name the configuration key: $outcome"
        )
        assert(still.isRight, "a refused delete must leave the cluster exactly where it was")
      }
    }
  }

  test("a cluster only the store declares is removed, and the registry stops resolving it") {
    val storedOnly = profile("prod", ProfileVersion.unsafe(1L), ProfileOrigin.Stored)

    rig(static = Nil, stored = List(storedOnly)).use { env =>
      for {
        before <- env.registry.resolve(Prod)
        _ <- env.logger.reset
        outcome <- env.writes.delete(Prod, ProfileVersion.unsafe(1L))
        after <- env.registry.resolve(Prod)
        entries <- env.logger.entries
      } yield {
        assert(before.isRight, "the fixture must start with the cluster present")
        assertEquals(outcome, Right(()))
        // Reloaded before answering: a caller that removed a cluster and could still read it back would
        // reasonably retry the delete.
        assertEquals(after.left.map(_.code), Left(ErrorCode.ClusterNotFound))

        val removedLogs = entries.filter(_.message == "a cluster was removed")
        assertEquals(removedLogs.size, 1, entries.toString)
        assertEquals(removedLogs.head.level, "info")
        assertEquals(
          removedLogs.head.context,
          Map(
            "service.name" -> ClusterService.Id.value,
            "operation" -> ClusterWriteUseCase.Operation,
            "cluster.id" -> "prod",
            "version.from" -> "1"
          )
        )
      }
    }
  }

  test("delete propagates store version conflict, logs a warning, and leaves the registry unchanged") {
    val storedOnly = profile("prod", ProfileVersion.unsafe(2L), ProfileOrigin.Stored)

    rig(static = Nil, stored = List(storedOnly)).use { env =>
      for {
        before <- env.registry.snapshot
        _ <- env.logger.reset
        outcome <- env.writes.delete(Prod, ProfileVersion.unsafe(1L))
        after <- env.registry.snapshot
        entries <- env.logger.entries
      } yield {
        assertEquals(outcome.left.map(_.code), Left(ErrorCode.ConfigVersionConflict))
        assertEquals(after, before)

        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, entries.toString)
        assert(warnings.head.message.contains("the cluster could not be removed"), warnings.head.message)
        assertEquals(
          warnings.head.context,
          Map(
            "service.name" -> ClusterService.Id.value,
            "operation" -> ClusterWriteUseCase.Operation,
            "cluster.id" -> "prod"
          )
        )
      }
    }
  }

  test("delete propagates store-unreachable errors, logs a warning, and leaves the registry unchanged") {
    val storedOnly = profile("prod", ProfileVersion.unsafe(2L), ProfileOrigin.Stored)

    rig(static = Nil, stored = List(storedOnly)).use { env =>
      for {
        before <- env.registry.snapshot
        _ <- env.store.fail(InfrastructureError.Unreachable("kui-store", "TimeoutException"))
        _ <- env.logger.reset
        outcome <- env.writes.delete(Prod, ProfileVersion.unsafe(2L))
        after <- env.registry.snapshot
        entries <- env.logger.entries
      } yield {
        assertEquals(outcome.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
        assertEquals(after, before)

        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, entries.toString)
        assert(warnings.head.message.contains("the cluster could not be removed"), warnings.head.message)
        assertEquals(warnings.head.context.get("cluster.id"), Some("prod"))
      }
    }
  }

  test("a cluster both sources declare is refused, because the file would put it straight back") {
    val overlaid = profile("prod", ProfileVersion.unsafe(2L), ProfileOrigin.StaticThenStored)

    rig(static = List(profile("prod", ProfileVersion.Static, ProfileOrigin.Static)), stored = List(overlaid))
      .use { env =>
        env.writes
          .delete(Prod, ProfileVersion.unsafe(2L))
          .map(outcome => assertEquals(outcome.left.map(_.code), Left(ErrorCode.InvalidState)))
      }
  }

  test("a cluster nothing declares is a 404 and not a silent success") {
    rig(static = Nil, stored = Nil).use { env =>
      env.writes
        .delete(Prod, ProfileVersion.Static)
        .map(outcome => assertEquals(outcome.left.map(_.code), Left(ErrorCode.ClusterNotFound)))
    }
  }

  test("actor-attributed put and delete forward actorId to store and emit structured audit logs") {
    val candidate = profile("prod", ProfileVersion.Static, ProfileOrigin.Stored, name = Some("Prod EU"))

    rig(static = Nil, stored = Nil).use { env =>
      for {
        _ <- env.logger.reset
        written <- env.writes.put(candidate, ProfileVersion.Static, "0123456789abcdef", "session")
        removed <- env.writes.delete(Prod, ProfileVersion.unsafe(1L), "fedcba9876543210", "bearer")
        calls <- env.store.calls
        entries <- env.logger.entries
      } yield {
        assert(written.isRight, written.toString)
        assertEquals(removed, Right(()))
        assert(calls.contains("put:prod@0:0123456789abcdef"), calls.toString)
        assert(calls.contains("delete:prod@1:fedcba9876543210"), calls.toString)

        val putLog = entries.find(_.message == "a cluster was written").getOrElse(fail(entries.toString))
        assertEquals(putLog.context.get("user.id"), Some("0123456789abcdef"))
        assertEquals(putLog.context.get("principal.kind"), Some("session"))
        assertEquals(putLog.context.get("outcome"), Some("succeeded"))
        assertEquals(putLog.context.get("version.from"), Some("0"))
        assertEquals(putLog.context.get("version.to"), Some("1"))

        val deleteLog = entries.find(_.message == "a cluster was removed").getOrElse(fail(entries.toString))
        assertEquals(deleteLog.context.get("user.id"), Some("fedcba9876543210"))
        assertEquals(deleteLog.context.get("principal.kind"), Some("bearer"))
        assertEquals(deleteLog.context.get("outcome"), Some("succeeded"))
        assertEquals(deleteLog.context.get("version.from"), Some("1"))
      }
    }
  }

  test("put rejects targets refused by bootstrapPolicy before touching the store or registry") {
    val refusedError = ApplicationError.Invalid(
      "the cluster is not valid",
      List(FieldError.of("bootstrapServers", "bootstrap address is not allowed by the deployment URL policy"))
    )
    val denyingPolicy = new BootstrapPolicy[IO] {
      def check(bootstrap: BootstrapServers) = IO.pure(Left(refusedError))
    }
    val candidate = profile("prod", ProfileVersion.Static, ProfileOrigin.Stored, name = Some("Prod EU"))

    rig(static = Nil, stored = Nil, bootstrapPolicy = denyingPolicy).use { env =>
      for {
        before <- env.registry.snapshot
        _ <- env.logger.reset
        outcome <- env.writes.put(candidate, ProfileVersion.Static, "0123456789abcdef", "session")
        after <- env.registry.snapshot
        calls <- env.store.calls
        entries <- env.logger.entries
      } yield {
        assertEquals(outcome, Left(refusedError))
        assertEquals(after, before)
        assert(
          !calls.exists(_.startsWith("put:")),
          s"store.put must not be called when bootstrapPolicy refuses: $calls"
        )

        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, entries.toString)
        assertEquals(warnings.head.context.get("outcome"), Some("rejected"))
        assertEquals(warnings.head.context.get("user.id"), Some("0123456789abcdef"))
        assertEquals(warnings.head.context.get("cluster.id"), Some("prod"))
      }
    }
  }

  test("put and delete preserve committed results and typed errors when logger fails or throws") {
    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("logger threw synchronously")
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

    val refusedError = ApplicationError.Invalid(
      "the cluster is not valid",
      List(FieldError.of("bootstrapServers", "bootstrap address is not allowed by the deployment URL policy"))
    )
    val denyingPolicy = new BootstrapPolicy[IO] {
      def check(bootstrap: BootstrapServers) = IO.pure(Left(refusedError))
    }

    val loggers: List[(String, StructuredLogger[IO])] = List(
      "raising-logger" -> new FailingStructuredLogger[IO](new RuntimeException("logger failed")),
      "throwing-logger" -> throwingLogger
    )

    loggers.traverse_ { case (label, badLogger) =>
      val candidate = profile("prod", ProfileVersion.Static, ProfileOrigin.Stored, name = Some("Prod EU"))
      val staticCluster = profile("fixed", ProfileVersion.Static, ProfileOrigin.Static, name = Some("Fixed"))

      rig(static = List(staticCluster), stored = Nil).use { env =>
        val writes = ClusterWriteUseCase.make[IO](env.registry, env.store, badLogger)
        val deniedWrites =
          ClusterWriteUseCase.make[IO](env.registry, env.store, badLogger, denyingPolicy)

        for {
          rejectedPut <- deniedWrites.put(candidate, ProfileVersion.Static, "actor-1", "session")
          created <- writes.put(candidate, ProfileVersion.Static, "actor-1", "session")
          conflictPut <- writes.put(candidate, ProfileVersion.Static, "actor-1", "session")
          notFoundDelete <- writes.delete(
            ClusterId.unsafe("missing"),
            ProfileVersion.unsafe(1L),
            "actor-1",
            "session"
          )
          staticDelete <- writes.delete(
            staticCluster.id,
            ProfileVersion.Static,
            "actor-1",
            "session"
          )
          conflictDelete <- writes.delete(Prod, ProfileVersion.unsafe(99L), "actor-1", "session")
          deleted <- writes.delete(Prod, ProfileVersion.unsafe(1L), "actor-1", "session")
          resolvedAfterDelete <- env.registry.resolve(Prod)
        } yield {
          assertEquals(rejectedPut, Left(refusedError), label)
          assertEquals(created.map(_.version), Right(ProfileVersion.unsafe(1L)), label)
          assertEquals(conflictPut.left.map(_.code), Left(ErrorCode.ConfigVersionConflict), label)
          assertEquals(notFoundDelete.left.map(_.code), Left(ErrorCode.ClusterNotFound), label)
          assertEquals(staticDelete.left.map(_.code), Left(ErrorCode.InvalidState), label)
          assertEquals(conflictDelete.left.map(_.code), Left(ErrorCode.ConfigVersionConflict), label)
          assertEquals(deleted, Right(()), label)
          assertEquals(resolvedAfterDelete.left.map(_.code), Left(ErrorCode.ClusterNotFound), label)
        }
      }
    }
  }
}
