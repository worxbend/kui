package kui.config.store

import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path}

import scala.concurrent.duration.*

import cats.effect.IO
import org.typelevel.log4cats.noop.NoOpFactory
import org.typelevel.log4cats.{LoggerFactory, SelfAwareStructuredLogger}

import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** That KUI runs with no Kafka store at all: a mounted directory is the whole truth, reads work, writes say
  * `NotConfigured` rather than failing, and one unreadable file costs one key instead of the store.
  *
  * This is the milestone's "with `kui.store.kafka.*` unset, everything else still passes" criterion, and it
  * is also why the port ships with two implementations before it has any consumers — a port with one
  * implementation is a port that has quietly assumed Kafka.
  */
final class FileConfigStoreSuite extends KuiIOSuite {

  private given LoggerFactory[IO] = NoOpFactory[IO]

  private def storeAt(root: Path): IO[ConfigStore[IO]] =
    FileConfigStore.resource[IO](root).allocated.map(_._1)

  private def defaultStore: IO[ConfigStore[IO]] = storeAt(StoreFixtures.fileStoreRoot())

  private val localKey = StoreKey(StoreSection.Cluster, "local")
  private val brokenKey = StoreKey(StoreSection.Cluster, "broken")

  test("readsEveryEnvelopeInTheTree") {
    for {
      store <- defaultStore
      local <- store.get(localKey)
      settings <- store.get(StoreKey.SettingsGlobal)
    } yield {
      assertEquals(local.map(_.version), Some(1L))
      assertEquals(settings.map(_.version), Some(4L))
      assertEquals(settings.flatMap(_.payload.hcursor.get[String]("theme").toOption), Some("dark"))
    }
  }

  test("listReturnsKeyOrderAndSkipsTombstones") {
    val root = StoreFixtures.fileStoreRoot()
    StoreFixtures.writeInto(
      root,
      "cluster/aardvark.json",
      """{"envelopeVersion":1,"key":"cluster/aardvark","version":2,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{}}"""
    )
    StoreFixtures.writeInto(
      root,
      "cluster/retired.json",
      """{"envelopeVersion":1,"key":"cluster/retired","version":9,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":true,"payload":{}}"""
    )
    for {
      store <- storeAt(root)
      clusters <- store.list(StoreSection.Cluster)
      settings <- store.list(StoreSection.Settings)
    } yield {
      assertEquals(clusters.map(_.key.render), List("cluster/aardvark", "cluster/local"))
      assertEquals(settings.map(_.key.render), List("settings/global"))
    }
  }

  test("missingRootIsAnEmptyStore") {
    // "No directory" and "an empty directory" are the same statement about a deployment, so neither is
    // an error.
    for {
      store <- storeAt(Path.of("/nonexistent/kui/store"))
      clusters <- store.list(StoreSection.Cluster)
      health <- store.health
    } yield {
      assertEquals(clusters, Nil)
      assert(!health.writable)
      assertEquals(health.unreadableKeys, Nil)
    }
  }

  test("brokenFileIsSkippedAndRecorded") {
    for {
      store <- defaultStore
      broken <- store.get(brokenKey)
      local <- store.get(localKey)
      health <- store.health
    } yield {
      assertEquals(broken, None)
      assert(local.isDefined, "one unreadable file must not cost the other keys")
      assertEquals(health.unreadableKeys, List(brokenKey))
    }
  }

  test("fileWhosePathDisagreesWithItsKeyIsSkipped") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    StoreFixtures.writeInto(
      root,
      "cluster/impostor.json",
      """{"envelopeVersion":1,"key":"cluster/somewhere-else","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{}}"""
    )
    for {
      store <- storeAt(root)
      clusters <- store.list(StoreSection.Cluster)
      health <- store.health
    } yield {
      assertEquals(clusters, Nil)
      assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Cluster, "impostor")))
    }
  }

  test("unsupportedEnvelopeVersionIsSkippedNotFatal") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    StoreFixtures.writeInto(
      root,
      "cluster/future.json",
      """{"envelopeVersion":99,"key":"cluster/future","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{}}"""
    )
    for {
      store <- storeAt(root)
      future <- store.get(StoreKey(StoreSection.Cluster, "future"))
      settings <- store.get(StoreKey.SettingsGlobal)
      health <- store.health
    } yield {
      assertEquals(future, None)
      assert(settings.isDefined)
      assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Cluster, "future")))
    }
  }

  test("nonPositiveRecordVersionIsSkippedAndRecordedAsUnreadable") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    StoreFixtures.writeInto(
      root,
      "cluster/zero.json",
      """{"envelopeVersion":1,"key":"cluster/zero","version":0,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{}}"""
    )
    StoreFixtures.writeInto(
      root,
      "cluster/negative.json",
      """{"envelopeVersion":1,"key":"cluster/negative","version":-2,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{}}"""
    )
    for {
      store <- storeAt(root)
      zero <- store.get(StoreKey(StoreSection.Cluster, "zero"))
      negative <- store.get(StoreKey(StoreSection.Cluster, "negative"))
      settings <- store.get(StoreKey.SettingsGlobal)
      health <- store.health
    } yield {
      assertEquals(zero, None)
      assertEquals(negative, None)
      assert(settings.isDefined)
      assertEquals(
        health.unreadableKeys.toSet,
        Set(StoreKey(StoreSection.Cluster, "zero"), StoreKey(StoreSection.Cluster, "negative"))
      )
    }
  }

  test("writesReportNotConfigured") {
    for {
      store <- defaultStore
      written <- store.put(localKey, io.circe.Json.obj(), Some(1L), "test")
      deleted <- store.delete(localKey, 1L, "test")
    } yield {
      assertEquals(written.left.map(_.code.wire), Left("KUI-STORE-NOT-CONFIGURED"))
      assertEquals(deleted.left.map(_.code.wire), Left("KUI-STORE-NOT-CONFIGURED"))
    }
  }

  test("changesIsEmptyAndDoesNotTerminateTheConsumer") {
    // A `changes.foreach` written against the Kafka adapter runs for the life of the process. It must
    // behave identically here rather than falling out of its loop the moment the file adapter is used,
    // so the stream is empty *and* never completes: a timeout is the pass condition.
    defaultStore.flatMap(store => store.changes.take(1).compile.drain.timeout(200.millis).attempt).map {
      case Left(_: java.util.concurrent.TimeoutException) => ()
      case other => fail(s"expected the changes stream to hang rather than complete, got $other")
    }
  }

  test("secretMarkerIsReturnedAsAMarker") {
    // Decision 1: the file adapter does not decrypt, because its whole point is running with no key.
    defaultStore.flatMap(_.get(localKey)).map { record =>
      val payload = record.map(_.payload).getOrElse(fail("cluster/local should have been read"))
      assertEquals(SecretJson.plaintextPaths(payload), List("security.password"))
    }
  }

  test("cipherNodeIsLeftAloneAndRecordedAsUnreadable") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    StoreFixtures.writeInto(
      root,
      "cluster/encrypted.json",
      """{"envelopeVersion":1,"key":"cluster/encrypted","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{"password":{"$enc":{"alg":"AES-256-GCM","keyId":"k1","iv":"AAAA","ct":"BBBB"}}}}"""
    )
    for {
      store <- storeAt(root)
      encrypted <- store.get(StoreKey(StoreSection.Cluster, "encrypted"))
      health <- store.health
    } yield {
      // Handing a caller a ciphertext as if it were a password defers the failure to a connection
      // attempt that cannot explain itself, so the record is withheld and named instead.
      assertEquals(encrypted, None)
      assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Cluster, "encrypted")))
    }
  }

  test("mixedPlaintextSecretAndCipherNodeIsRejectedAndRecordedAsUnreadable") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    StoreFixtures.writeInto(
      root,
      "cluster/mixed.json",
      """{"envelopeVersion":1,"key":"cluster/mixed","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{"security":{"password":{"$secret":"plain"},"truststorePassword":{"$enc":{"alg":"AES-256-GCM","keyId":"k1","iv":"AAAA","ct":"BBBB"}}}}}"""
    )
    for {
      store <- storeAt(root)
      mixed <- store.get(StoreKey(StoreSection.Cluster, "mixed"))
      health <- store.health
    } yield {
      assertEquals(mixed, None)
      assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Cluster, "mixed")))
    }
  }

  test("literalEncTextAndNonMarkerObjectsAreAccepted") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    StoreFixtures.writeInto(
      root,
      "cluster/literal-enc.json",
      """{"envelopeVersion":1,"key":"cluster/literal-enc","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{"displayName":"$enc","note":"mentions \"$enc\" in prose","metadata":{"$enc":"not-a-marker","other":true}}}"""
    )
    for {
      store <- storeAt(root)
      loaded <- store.get(StoreKey(StoreSection.Cluster, "literal-enc"))
      health <- store.health
    } yield {
      assert(loaded.isDefined, "literal \"$enc\" text and non-marker objects must not false-positive")
      assertEquals(health.unreadableKeys, Nil)
    }
  }

  test("emptyStoreSatisfiesTheSameContract") {
    val store = ConfigStore.empty[IO]
    for {
      clusters <- store.list(StoreSection.Cluster)
      got <- store.get(localKey)
      written <- store.put(localKey, io.circe.Json.obj(), None, "test")
      deleted <- store.delete(localKey, 1L, "test")
      health <- store.health
      hangs <- store.changes.take(1).compile.drain.timeout(200.millis).attempt
    } yield {
      assertEquals(clusters, Nil)
      assertEquals(got, None)
      assertEquals(written.left.map(_.code.wire), Left("KUI-STORE-NOT-CONFIGURED"))
      assertEquals(deleted.left.map(_.code.wire), Left("KUI-STORE-NOT-CONFIGURED"))
      assert(!health.writable)
      assert(hangs.isLeft, "the empty store's changes stream must not complete either")
    }
  }

  test("aDirectoryThatIsNotReadableJsonNeverStopsStartup") {
    val root = StoreFixtures.fileStoreRoot()
    val _ = Files.createDirectories(root.resolve("cluster/nested/deeper"))
    storeAt(root)
      .flatMap(_.list(StoreSection.Cluster))
      .map(records => assertEquals(records.map(_.key.render), List("cluster/local")))
  }

  private def capturingFactory(logger: FakeStructuredLogger[IO]): LoggerFactory[IO] = {
    val selfAware: SelfAwareStructuredLogger[IO] = new SelfAwareStructuredLogger[IO] {
      def isTraceEnabled: IO[Boolean] = IO.pure(true)
      def isDebugEnabled: IO[Boolean] = IO.pure(true)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)
      def trace(message: => String): IO[Unit] = logger.trace(message)
      def debug(message: => String): IO[Unit] = logger.debug(message)
      def info(message: => String): IO[Unit] = logger.info(message)
      def warn(message: => String): IO[Unit] = logger.warn(message)
      def error(message: => String): IO[Unit] = logger.error(message)
      def trace(t: Throwable)(message: => String): IO[Unit] = logger.trace(t)(message)
      def debug(t: Throwable)(message: => String): IO[Unit] = logger.debug(t)(message)
      def info(t: Throwable)(message: => String): IO[Unit] = logger.info(t)(message)
      def warn(t: Throwable)(message: => String): IO[Unit] = logger.warn(t)(message)
      def error(t: Throwable)(message: => String): IO[Unit] = logger.error(t)(message)
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = logger.trace(ctx)(message)
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = logger.debug(ctx)(message)
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = logger.info(ctx)(message)
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = logger.warn(ctx)(message)
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = logger.error(ctx)(message)
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.trace(ctx, t)(message)
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.debug(ctx, t)(message)
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.info(ctx, t)(message)
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.warn(ctx, t)(message)
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        logger.error(ctx, t)(message)
    }
    new LoggerFactory[IO] {
      def getLoggerFromName(name: String): SelfAwareStructuredLogger[IO] = selfAware
      def fromName(name: String): IO[SelfAwareStructuredLogger[IO]] = IO.pure(selfAware)
    }
  }

  test("unreadableSectionAndRootDirectoriesAreWarnedAndMarkedUnreadable") {
    val root = StoreFixtures.fileStoreRoot(List("cluster/local.json", "settings/global.json"))
    val clusterDir = root.resolve("cluster")
    val restore755 = PosixFilePermissions.fromString("rwxr-xr-x")
    val noPerms = PosixFilePermissions.fromString("---------")

    IO.blocking(Files.setPosixFilePermissions(clusterDir, noPerms))
      .bracket { _ =>
        IO.blocking(Files.isReadable(clusterDir)).flatMap { stillReadable =>
          // Skip permission-denial assertions only when running as a superuser that bypasses POSIX mode 000.
          if stillReadable then IO.unit
          else
            for {
              logger <- FakeStructuredLogger[IO]
              store <- FileConfigStore
                .resource[IO](root)(using IO.asyncForIO, capturingFactory(logger))
                .allocated
                .map(_._1)
              settings <- store.get(StoreKey.SettingsGlobal)
              health <- store.health
              entries <- logger.entries
            } yield {
              assert(settings.isDefined, "other readable sections must still load")
              assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Cluster, "directory")))
              assert(
                entries.exists(e => e.level == "warn" && e.message.contains("could not be listed")),
                entries.toString
              )
            }
        }
      }(_ => IO.blocking(Files.setPosixFilePermissions(clusterDir, restore755)).void) >>
      IO.blocking(Files.setPosixFilePermissions(root, noPerms))
        .bracket { _ =>
          IO.blocking(Files.isReadable(root)).flatMap { stillReadable =>
            if stillReadable then IO.unit
            else
              for {
                logger <- FakeStructuredLogger[IO]
                store <- FileConfigStore
                  .resource[IO](root)(using IO.asyncForIO, capturingFactory(logger))
                  .allocated
                  .map(_._1)
                health <- store.health
                entries <- logger.entries
              } yield {
                assertEquals(health.unreadableKeys, List(StoreKey(StoreSection.Other("unreadable"), "root")))
                assert(
                  entries.exists(e => e.level == "warn" && e.message.contains("could not be listed")),
                  entries.toString
                )
              }
          }
        }(_ => IO.blocking(Files.setPosixFilePermissions(root, restore755)).void)
  }

  test("nonRegularJsonPathAndOversizedFileAreSkippedAndMarkedUnreadable") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    val _ = Files.createDirectories(root.resolve("cluster/not-a-file.json"))
    val padding = "x" * 512
    StoreFixtures.writeInto(
      root,
      "cluster/oversized.json",
      s"""{"envelopeVersion":1,"key":"cluster/oversized","version":1,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{"pad":"$padding"}}"""
    )

    for {
      logger <- FakeStructuredLogger[IO]
      store <- FileConfigStore
        .resource[IO](root, maxFileBytes = 256L)(using IO.asyncForIO, capturingFactory(logger))
        .allocated
        .map(_._1)
      settings <- store.get(StoreKey.SettingsGlobal)
      oversized <- store.get(StoreKey(StoreSection.Cluster, "oversized"))
      health <- store.health
      entries <- logger.entries
    } yield {
      assert(settings.isDefined, "normal files within cap must still load")
      assertEquals(oversized, None)
      assertEquals(
        health.unreadableKeys.toSet,
        Set(
          StoreKey(StoreSection.Cluster, "not-a-file"),
          StoreKey(StoreSection.Cluster, "oversized")
        )
      )
      assert(
        entries.exists(e => e.level == "warn" && e.message.contains("not a regular file")),
        entries.toString
      )
      assert(
        entries.exists(e => e.level == "warn" && e.message.contains("exceeding the limit")),
        entries.toString
      )
    }
  }

  test("symlinkToRegularFileRemainsReadableForConfigMapMounts") {
    val root = StoreFixtures.fileStoreRoot(List("settings/global.json"))
    val backing = Files.createTempFile("kui-configmap-target", ".json")
    backing.toFile.deleteOnExit()
    val _ = Files.writeString(
      backing,
      """{"envelopeVersion":1,"key":"cluster/linked","version":2,"updatedAt":"2026-09-03T09:00:00Z","updatedBy":"gitops","deleted":false,"payload":{}}"""
    )
    val clusterDir = root.resolve("cluster")
    val _ = Files.createDirectories(clusterDir)
    val _ = Files.createSymbolicLink(clusterDir.resolve("linked.json"), backing)

    for {
      store <- storeAt(root)
      linked <- store.get(StoreKey(StoreSection.Cluster, "linked"))
      health <- store.health
    } yield {
      assertEquals(linked.map(_.version), Some(2L))
      assertEquals(health.unreadableKeys, Nil)
    }
  }

  test("readOnlyPrecomputesSortedLiveRecordsPerSectionAndExcludesTombstones") {
    val at = java.time.Instant.parse("2026-09-03T10:00:00Z")
    val cZeta = StoreKey(StoreSection.Cluster, "zeta")
    val cAlpha = StoreKey(StoreSection.Cluster, "alpha")
    val cDead = StoreKey(StoreSection.Cluster, "dead")
    val sGlobal = StoreKey.SettingsGlobal
    val store = ConfigStore.readOnly[IO](
      Map(
        cZeta -> StoreRecord(1, cZeta, 1L, at, "gitops", deleted = false, io.circe.Json.obj()),
        cAlpha -> StoreRecord(1, cAlpha, 1L, at, "gitops", deleted = false, io.circe.Json.obj()),
        cDead -> StoreRecord.tombstone(cDead, 2L, "gitops", at),
        sGlobal -> StoreRecord(1, sGlobal, 1L, at, "gitops", deleted = false, io.circe.Json.obj())
      ),
      StoreHealth.ReadOnly("test", Nil)
    )
    for {
      clusters <- store.list(StoreSection.Cluster)
      settings <- store.list(StoreSection.Settings)
      alerts <- store.list(StoreSection.Alerts)
      dead <- store.get(cDead)
    } yield {
      assertEquals(clusters.map(_.key.render), List("cluster/alpha", "cluster/zeta"))
      assertEquals(settings.map(_.key.render), List("settings/global"))
      assertEquals(alerts, Nil)
      assertEquals(dead, None)
    }
  }
}
