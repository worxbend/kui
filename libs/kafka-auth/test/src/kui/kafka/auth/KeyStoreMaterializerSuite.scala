package kui.kafka.auth

import java.io.ByteArrayOutputStream
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.nio.charset.StandardCharsets
import java.nio.file.attribute.PosixFilePermission
import java.nio.file.{Files as JFiles, Path as JPath}
import java.security.KeyStore
import java.util.Base64

import scala.jdk.CollectionConverters.*
import scala.util.Using

import cats.effect.{Async, Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import fs2.io.file.{FileHandle, Files, Flag, Flags, Path, WriteCursor}

import kui.kafka.auth.ClientPropertyRenderer.StoreRole
import kui.kernel.cluster.*
import kui.kernel.error.InfrastructureError
import kui.kernel.{ClusterId, Secret}
import kui.testkit.KuiIOSuite

/** That a keystore pasted into configuration becomes a real, openable, private file — and stops existing the
  * moment the client that needed it does.
  */
final class KeyStoreMaterializerSuite extends KuiIOSuite {

  private val id: ClusterId = ClusterId.unsafe("prod")
  private val storePassword = "changeit".toCharArray

  /** An empty but structurally valid store of the given type, base64-encoded the way an operator would paste
    * it into YAML. Empty is enough: what is under test is that the bytes survive the round trip to disk
    * intact, which `KeyStore.load` proves by not failing.
    */
  private def storeBase64(kind: String): String = {
    val store = KeyStore.getInstance(kind)
    store.load(null, storePassword)

    val bytes = new ByteArrayOutputStream()
    store.store(bytes, storePassword)

    Base64.getEncoder.encodeToString(bytes.toByteArray)
  }

  private def connection(security: ClusterSecurity): ClusterConnection = ClusterConnection(
    id = id,
    bootstrapServers = BootstrapServers.unsafe("broker:9093"),
    security = security,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def inlineTruststore(kind: StoreType, base64: String): ClusterSecurity =
    ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.Inline(Secret(base64)), Some(Secret("changeit")), kind))
      )
    )

  private def withTemporaryBase[A](use: Path => IO[A]): IO[A] =
    Resource
      .make(IO(Path.fromNioPath(JFiles.createTempDirectory("kui-materializer-suite"))))(dir =>
        Files[IO].deleteRecursively(dir).attempt.void
      )
      .use(use)

  private def loadable(path: String, kind: String): IO[Unit] = IO {
    val store = KeyStore.getInstance(kind)
    Using.resource(JFiles.newInputStream(JPath.of(path)))(store.load(_, storePassword))
  }

  test("inlineJksBecomesALoadableKeyStore") {
    val security = inlineTruststore(StoreType.Jks, storeBase64("JKS"))

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use {
        case Left(error) => IO(fail(error.message))
        case Right(paths) =>
          val path = paths.getOrElse(StoreRole.TrustStore, fail("no truststore path"))
          loadable(path, "JKS")
      }
  }

  test("inlinePkcs12BecomesALoadableKeyStore") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use {
        case Left(error) => IO(fail(error.message))
        case Right(paths) =>
          val path = paths.getOrElse(StoreRole.TrustStore, fail("no truststore path"))
          loadable(path, "PKCS12")
      }
  }

  test("pemNeedsNoFile") {
    val pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    val security = inlineTruststore(
      StoreType.Pem,
      Base64.getEncoder.encodeToString(pem.getBytes(StandardCharsets.UTF_8))
    )

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use(result => IO(assertEquals(result, Right(Map.empty[StoreRole, String]))))
  }

  test("fromPathIsPassedThroughUnchanged") {
    // KUI never copies a file the operator already mounted: the copy would be a second private key
    // on disk with a lifetime nobody thought about.
    val security = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.FromPath("/etc/kui/t.p12"), None, StoreType.Pkcs12))
      )
    )

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use(result => IO(assertEquals(result, Right(Map.empty[StoreRole, String]))))
  }

  test("filesAreOwnerOnly") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use {
        case Left(error) => IO(fail(error.message))
        case Right(paths) =>
          IO {
            val file = JPath.of(paths.getOrElse(StoreRole.TrustStore, fail("no path")))
            val directory = file.getParent

            assertEquals(
              JFiles.getPosixFilePermissions(file).asScala.toSet,
              Set(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)
            )
            assertEquals(
              JFiles.getPosixFilePermissions(directory).asScala.toSet,
              Set(
                PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE,
                PosixFilePermission.OWNER_EXECUTE
              )
            )
          }
      }
  }

  test("a store that fails half-way is zeroed and unlinked before the caller's scope closes") {
    /*
     * The truststore is written first and succeeds; the keystore then fails while its permissions are
     * being narrowed. Without an immediate clean-up the truststore — real key material — would sit on
     * disk for as long as the caller kept the (failed) resource open. The assertion runs INSIDE `use`,
     * so only an eager clean-up can satisfy it; the release at scope exit cannot.
     */
    val security = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(
          TrustStoreRef(StoreSource.Inline(Secret(storeBase64("PKCS12"))), None, StoreType.Pkcs12)
        ),
        keystore = Some(
          KeyStoreRef(StoreSource.Inline(Secret(storeBase64("JKS"))), None, None, StoreType.Jks)
        )
      )
    )
    val delegate = Files[IO]

    val handler: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) =>
      if method.getName == "setPosixPermissions" && args != null &&
        args.headOption.exists(_.toString.endsWith("keystore"))
      then IO.raiseError[Unit](new java.io.IOException("disk full"))
      else if args == null then method.invoke(delegate)
      else method.invoke(delegate, args*)

    val failingKeystoreFiles: Files[IO] = Proxy
      .newProxyInstance(classOf[Files[IO]].getClassLoader, Array(classOf[Files[IO]]), handler)
      .asInstanceOf[Files[IO]]

    withTemporaryBase { base =>
      for {
        during <- KeyStoreMaterializer
          .resource[IO](connection(security), Some(base))(using Async[IO], failingKeystoreFiles)
          .use { outcome =>
            IO(Using.resource(JFiles.list(base.toNioPath))(_.toList.asScala.toList)).map(outcome -> _)
          }
        after <- IO(Using.resource(JFiles.list(base.toNioPath))(_.toList.asScala.toList))
      } yield {
        assert(
          during._1.left.toOption.exists {
            case _: InfrastructureError.Unreachable => true
            case _ => false
          },
          s"expected InfrastructureError.Unreachable, got: ${during._1}"
        )
        assertEquals(during._2, Nil, s"partial key material outlived the failed write: ${during._2}")
        assertEquals(after, Nil)
      }
    }
  }

  test("a materialized store is overwritten before it is unlinked, not merely deleted") {
    /*
     * Ungated until now: dropping the zero-fill from `cleanUp` — deleting the directory without
     * overwriting anything first — left `./mill libs.kafkaAuth.test` green. The directory goes in the same
     * release, so every other case here can only observe that it is gone, which it is either way.
     *
     * A second hard link to the same inode, taken while the resource is open, is what makes the overwrite
     * observable without a seam in the production class. Unlinking the materialized path leaves the inode
     * alive under the second name, and what is in it is whatever the last write left there. That is not a
     * contrivance: it is the shape of the failure the overwrite exists for. `cleanUp`'s own comment names
     * the two — "a container image layer or a heap dump taken while the process is still running" — and
     * both are second references to bytes KUI believes it has deleted.
     *
     * The link is made inside the base directory the materializer was given rather than in a second
     * temporary one, so it is certainly on the same filesystem; `deleteRecursively` removes the
     * materializer's own directory under it and not the base.
     */
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    withTemporaryBase { base =>
      val link = base.toNioPath.resolve("witness")
      for {
        original <- KeyStoreMaterializer
          .resource[IO](connection(security), Some(base))
          .use {
            case Left(error) => IO(fail(error.message))
            case Right(paths) =>
              IO {
                val file = JPath.of(paths.getOrElse(StoreRole.TrustStore, fail("no path")))
                // A filesystem with no hard links cannot answer the question this case asks, and a
                // failure there would be a fact about the filesystem rather than about KUI.
                val linked =
                  try { val _ = JFiles.createLink(link, file); true }
                  catch { case _: UnsupportedOperationException => false }

                assume(linked, "this filesystem does not support hard links")
                JFiles.readAllBytes(file).toList
              }
          }
        survived <- IO(JFiles.readAllBytes(link).toList)
      } yield {
        assert(original.nonEmpty, "the fixture wrote no bytes at all, so the case would pass vacuously")
        assert(
          original.exists(_ != 0.toByte),
          "an empty PKCS12 store is already all zeroes, so this case could not tell the two apart"
        )
        assertEquals(
          survived.length,
          original.length,
          "the file was truncated rather than overwritten, which leaves the old bytes in the freed blocks"
        )
        assert(
          survived.forall(_ == 0.toByte),
          "the keystore's bytes survived the release under a second reference to the same inode"
        )
      }
    }
  }

  /** What the wipe did to the filesystem, in the order it did it. */
  private enum WipeStep {
    case Opened(file: String, flags: Flags)
    case Forced
    case Deleted(directory: String)
  }

  /** A `Files` that records the wipe's three observable steps and otherwise delegates.
    *
    * `writeCursor` is the only way into a file that `cleanUp` uses, so it records the flags. `writeStore`
    * goes through `writeAll`, which opens its cursor inside the real `Files` and is never seen here. The
    * cursor's handle is wrapped in its turn, so that `force` is recorded when it completes.
    */
  private def recordingFiles(steps: Ref[IO, List[WipeStep]]): Files[IO] = {
    val delegate = Files[IO]
    def record(step: WipeStep): IO[Unit] = steps.update(_ :+ step)

    def recordingHandle(handle: FileHandle[IO]): FileHandle[IO] = {
      val onHandle: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) => {
        val result = if args == null then method.invoke(handle) else method.invoke(handle, args*)
        if method.getName == "force" then result.asInstanceOf[IO[Unit]].flatTap(_ => record(WipeStep.Forced))
        else result
      }
      Proxy
        .newProxyInstance(classOf[FileHandle[IO]].getClassLoader, Array(classOf[FileHandle[IO]]), onHandle)
        .asInstanceOf[FileHandle[IO]]
    }

    val onFiles: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) =>
      (method.getName, args) match {
        case ("writeCursor", arguments: Array[Object]) =>
          method
            .invoke(delegate, arguments*)
            .asInstanceOf[Resource[IO, WriteCursor[IO]]]
            .evalTap(_ => record(WipeStep.Opened(arguments(0).toString, arguments(1).asInstanceOf[Flags])))
            .map(cursor => WriteCursor(recordingHandle(cursor.file), cursor.offset))
        case ("deleteRecursively", arguments: Array[Object]) =>
          record(WipeStep.Deleted(arguments(0).toString)) >>
            method.invoke(delegate, arguments*).asInstanceOf[IO[Unit]]
        case (_, arguments: Array[Object]) => method.invoke(delegate, arguments*)
        case (_, null) => method.invoke(delegate)
      }

    Proxy
      .newProxyInstance(classOf[Files[IO]].getClassLoader, Array(classOf[Files[IO]]), onFiles)
      .asInstanceOf[Files[IO]]
  }

  test("the wipe overwrites a store in place and flushes it before the directory is deleted") {
    /*
     * `Flags.Write` is Write + Create + Truncate. Opened with it, the wipe first truncated the store to
     * zero bytes, which handed the key's blocks back to the filesystem with the key still in them, and the
     * zeroes then landed on newly allocated blocks. Nothing forced them out either, and the kernel rarely
     * writes back the dirty pages of a file that is about to be unlinked. The hard-link witness above
     * cannot see this: an inode truncated and rewritten reads back as the same number of zeroes. So this
     * case watches the calls.
     */
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    for {
      steps <- Ref.of[IO, List[WipeStep]](Nil)
      path <- KeyStoreMaterializer
        .resource[IO](connection(security))(using Async[IO], recordingFiles(steps))
        .use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) => IO.pure(paths.getOrElse(StoreRole.TrustStore, fail("no path")))
        }
      recorded <- steps.get
    } yield {
      val file = JPath.of(path)
      recorded match {
        case List(WipeStep.Opened(opened, flags), WipeStep.Forced, WipeStep.Deleted(directory)) =>
          assertEquals(opened, path)
          assertEquals(directory, file.getParent.toString)
          assert(flags.contains(Flag.Write), s"the wipe did not open the store for writing: $flags")
          assert(
            !flags.contains(Flag.Truncate),
            s"the wipe truncated the store before overwriting it: $flags"
          )
          assert(!flags.contains(Flag.Append), s"the wipe appended zeroes after the key: $flags")
        case other => fail(s"expected open, force, then delete, got $other")
      }
      assert(!JFiles.exists(file), s"$file survived the resource")
      assert(!JFiles.exists(file.getParent), s"${file.getParent} survived the resource")
    }
  }

  test("filesAreDeletedOnRelease") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    for {
      path <- KeyStoreMaterializer
        .resource[IO](connection(security))
        .use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) => IO.pure(paths.getOrElse(StoreRole.TrustStore, fail("no path")))
        }
      file = JPath.of(path)
    } yield {
      assert(!JFiles.exists(file), s"$file survived the resource")
      assert(!JFiles.exists(file.getParent), s"${file.getParent} survived the resource")
    }
  }

  test("filesAreDeletedWhenTheBodyFails") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    for {
      captured <- Ref.of[IO, Option[String]](None)
      outcome <- KeyStoreMaterializer
        .resource[IO](connection(security))
        .use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) =>
            captured.set(paths.get(StoreRole.TrustStore)) >>
              IO.raiseError[Unit](new RuntimeException("the body failed"))
        }
        .attempt
      path <- captured.get
    } yield {
      assertEquals(outcome.left.toOption.map(_.getMessage), Some("the body failed"))
      val file = JPath.of(path.getOrElse(fail("no truststore path was captured")))
      assert(!JFiles.exists(file), "the keystore survived a failed body")
      assert(!JFiles.exists(file.getParent), s"${file.getParent} survived a failed body")
    }
  }

  test("filesAreDeletedWhenTheBodyIsCancelled") {
    // The release has to run on cancellation too. A cancelled client startup that left a private
    // key on disk would be a leak nobody sees until an image is inspected.
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    for {
      captured <- Deferred[IO, String]
      fiber <- KeyStoreMaterializer
        .resource[IO](connection(security))
        .use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) =>
            val path = paths.getOrElse(StoreRole.TrustStore, fail("no path"))
            captured.complete(path).void >> IO.never[Unit]
        }
        .start
      path <- captured.get
      _ <- fiber.cancel
    } yield {
      val file = JPath.of(path)
      assert(!JFiles.exists(file), "the keystore survived cancellation")
      assert(!JFiles.exists(file.getParent), s"${file.getParent} survived cancellation")
    }
  }

  test("theStoreIsWrittenIntoTheDirectoryItWasGiven") {
    // The `baseDirectory` parameter exists so that a deployment with a read-only `/tmp` can point
    // materialization at a mounted tmpfs. This is the test that it is honoured at all.
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))

    withTemporaryBase { base =>
      KeyStoreMaterializer
        .resource[IO](connection(security), Some(base))
        .use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) => IO.pure(paths.getOrElse(StoreRole.TrustStore, fail("no path")))
        }
        .map { path =>
          assert(path.startsWith(base.toString), s"$path is not under $base")
          assert(!JFiles.exists(JPath.of(path)), "the store outlived its resource")
        }
    }
  }

  test("noSecretAppearsInTheErrorWhenTheBase64IsInvalid") {
    val security = inlineTruststore(StoreType.Pkcs12, "!!!! not base64 !!!!")

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use {
        case Right(_) => IO(fail("a malformed base64 store was accepted"))
        case Left(error) =>
          IO {
            assert(error.message.contains("ssl.truststore.location"), error.message)
            assert(!error.message.contains("!!!!"), "the error echoed the configured value")
          }
      }
  }

  test("dualInvalidBase64StoresAccumulateBothFieldErrors") {
    val security = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(
          TrustStoreRef(StoreSource.Inline(Secret("!!!! bad truststore !!!!")), None, StoreType.Pkcs12)
        ),
        keystore = Some(
          KeyStoreRef(StoreSource.Inline(Secret("@@@@ bad keystore @@@@")), None, None, StoreType.Jks)
        )
      )
    )

    KeyStoreMaterializer
      .resource[IO](connection(security))
      .use {
        case Right(_) => IO(fail("malformed base64 stores were accepted"))
        case Left(error) =>
          IO {
            assertEquals(
              error.details.flatMap(_.field),
              List("ssl.truststore.location", "ssl.keystore.location")
            )
            assert(error.message.contains("ssl.truststore.location"), error.message)
            assert(error.message.contains("ssl.keystore.location"), error.message)
            assert(!error.message.contains("!!!!"), "the error echoed the truststore value")
            assert(!error.message.contains("@@@@"), "the error echoed the keystore value")
          }
      }
  }

  test("theDirectoryNameCarriesTheClusterId") {
    assertEquals(KeyStoreMaterializer.directoryName(id, "abcd1234"), "kui-kafka-auth-prod-abcd1234")
  }

  test("atomicTempDirectoryCreationHonoursNonExistentBaseAndSeparatesClients") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))
    val expectedPrefix = KeyStoreMaterializer.directoryName(id, "")

    withTemporaryBase { parent =>
      val nestedBase = Path.fromNioPath(parent.toNioPath.resolve("nested-tmpfs"))
      for {
        result <- (
          KeyStoreMaterializer.resource[IO](connection(security), Some(nestedBase)),
          KeyStoreMaterializer.resource[IO](connection(security), Some(nestedBase))
        ).tupled.use { (first, second) =>
          IO {
            val firstDir = JPath
              .of(
                first
                  .fold(e => fail(e.message), _.getOrElse(StoreRole.TrustStore, fail("no path")))
              )
              .getParent
            val secondDir = JPath
              .of(
                second
                  .fold(e => fail(e.message), _.getOrElse(StoreRole.TrustStore, fail("no path")))
              )
              .getParent

            assertEquals(firstDir.getParent, nestedBase.toNioPath)
            assertEquals(secondDir.getParent, nestedBase.toNioPath)
            assert(firstDir.getFileName.toString.startsWith(expectedPrefix), firstDir.toString)
            assert(secondDir.getFileName.toString.startsWith(expectedPrefix), secondDir.toString)
            assertNotEquals(firstDir, secondDir)
            assertEquals(
              JFiles.getPosixFilePermissions(firstDir).asScala.toSet,
              Set(
                PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE,
                PosixFilePermission.OWNER_EXECUTE
              )
            )
            (firstDir, secondDir)
          }
        }
        remaining <- IO(Using.resource(JFiles.list(nestedBase.toNioPath))(_.toList.asScala.toList))
      } yield {
        assert(!JFiles.exists(result._1), s"${result._1} survived release")
        assert(!JFiles.exists(result._2), s"${result._2} survived release")
        assertEquals(remaining, Nil)
      }
    }
  }

  test("createdDirectoryIsCleanedUpWhenSetPosixPermissionsFails") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))
    val delegate = Files[IO]

    val handler: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) =>
      if method.getName == "setPosixPermissions" then
        IO.raiseError[Unit](new UnsupportedOperationException("non-POSIX filesystem"))
      else if args == null then method.invoke(delegate)
      else method.invoke(delegate, args*)

    val failingPosixFiles: Files[IO] = Proxy
      .newProxyInstance(classOf[Files[IO]].getClassLoader, Array(classOf[Files[IO]]), handler)
      .asInstanceOf[Files[IO]]

    withTemporaryBase { base =>
      for {
        outcome <- KeyStoreMaterializer
          .resource[IO](connection(security), Some(base))(using Async[IO], failingPosixFiles)
          .use(IO.pure)
        remaining <- IO(Using.resource(JFiles.list(base.toNioPath))(_.toList.asScala.toList))
      } yield {
        assert(
          outcome.left.toOption.exists {
            case _: InfrastructureError.Unreachable => true
            case _ => false
          },
          s"expected InfrastructureError.Unreachable, got: $outcome"
        )
        assertEquals(
          remaining,
          Nil,
          s"temp directory leaked after setPosixPermissions failure: $remaining"
        )
      }
    }
  }

  test("deleteRecursively still removes keystore files when Files.list fails during cleanUp") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))
    val delegate = Files[IO]

    withTemporaryBase { base =>
      for {
        deleteCalled <- Ref.of[IO, Boolean](false)
        handler: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) =>
          (method.getName, args) match {
            case ("list", _) =>
              Stream.raiseError[IO](new java.io.IOException("cannot list directory"))
            case ("deleteRecursively", arguments: Array[Object]) =>
              deleteCalled.set(true) >> method.invoke(delegate, arguments*).asInstanceOf[IO[Unit]]
            case (_, arguments: Array[Object]) => method.invoke(delegate, arguments*)
            case (_, null) => method.invoke(delegate)
          }
        failingListFiles: Files[IO] = Proxy
          .newProxyInstance(classOf[Files[IO]].getClassLoader, Array(classOf[Files[IO]]), handler)
          .asInstanceOf[Files[IO]]
        path <- KeyStoreMaterializer
          .resource[IO](connection(security), Some(base))(using Async[IO], failingListFiles)
          .use {
            case Left(error) => IO(fail(error.message))
            case Right(paths) => IO.pure(paths.getOrElse(StoreRole.TrustStore, fail("no path")))
          }
        didDelete <- deleteCalled.get
        remaining <- IO(Using.resource(JFiles.list(base.toNioPath))(_.toList.asScala.toList))
      } yield {
        val file = JPath.of(path)
        assert(didDelete, "deleteRecursively did not run after Files.list failed")
        assert(!JFiles.exists(file), s"$file survived cleanup when Files.list failed")
        assert(!JFiles.exists(file.getParent), s"${file.getParent} survived cleanup when Files.list failed")
        assertEquals(remaining, Nil)
      }
    }
  }

  test("decoded inline buffers are zeroed after write and repeated resource acquisitions succeed") {
    val security = inlineTruststore(StoreType.Pkcs12, storeBase64("PKCS12"))
    val delegate = Files[IO]

    def capturingFiles(
        captured: Ref[IO, List[(Array[Byte], List[Byte])]],
        failSetPerms: Boolean = false
    ): Files[IO] = {
      val onFiles: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) =>
        (method.getName, args) match {
          case ("writeAll", arguments: Array[Object]) =>
            val pipe = method.invoke(delegate, arguments*).asInstanceOf[fs2.Pipe[IO, Byte, Nothing]]
            val intercepted: fs2.Pipe[IO, Byte, Nothing] = in =>
              in.chunks
                .evalTap {
                  case slice: fs2.Chunk.ArraySlice[Byte] =>
                    captured.update(_ :+ (slice.values, slice.toList))
                  case _ => IO.unit
                }
                .unchunks
                .through(pipe)
            intercepted
          case ("setPosixPermissions", arguments: Array[Object])
              if failSetPerms && arguments.headOption.exists(_.toString.endsWith("truststore")) =>
            IO.raiseError[Unit](new java.io.IOException("simulated write failure"))
          case (_, arguments: Array[Object]) => method.invoke(delegate, arguments*)
          case (_, null) => method.invoke(delegate)
        }

      Proxy
        .newProxyInstance(classOf[Files[IO]].getClassLoader, Array(classOf[Files[IO]]), onFiles)
        .asInstanceOf[Files[IO]]
    }

    withTemporaryBase { base =>
      for {
        captured <- Ref.of[IO, List[(Array[Byte], List[Byte])]](Nil)
        sharedResource = KeyStoreMaterializer.resource[IO](connection(security), Some(base))(using
          Async[IO],
          capturingFiles(captured)
        )
        _ <- sharedResource.use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) =>
            val path = paths.getOrElse(StoreRole.TrustStore, fail("no truststore path"))
            for {
              _ <- loadable(path, "PKCS12")
              seen <- captured.get
            } yield {
              assertEquals(seen.size, 1, s"expected 1 written buffer, got ${seen.size}")
              val (buffer, snapshot) = seen.head
              assert(snapshot.exists(_ != 0.toByte), "fixture bytes were already all zeroes")
              assert(
                buffer.forall(_ == 0.toByte),
                "decoded keystore buffer still held non-zero key bytes while Resource was open"
              )
            }
        }
        // Re-acquiring the exact same Resource value must decode fresh bytes, write a loadable store,
        // and zero the newly allocated buffer as well.
        _ <- sharedResource.use {
          case Left(error) => IO(fail(error.message))
          case Right(paths) =>
            val path = paths.getOrElse(StoreRole.TrustStore, fail("no truststore path on re-acquire"))
            for {
              _ <- loadable(path, "PKCS12")
              seen <- captured.get
            } yield {
              assertEquals(seen.size, 2, s"expected 2 written buffers across acquisitions, got ${seen.size}")
              assert(!(seen(0)._1 eq seen(1)._1), "repeated acquisition reused the same byte array")
              assert(seen(1)._2.exists(_ != 0.toByte), "second acquisition wrote all zeroes")
              assert(
                seen(1)._1.forall(_ == 0.toByte),
                "second acquisition buffer still held non-zero key bytes while Resource was open"
              )
            }
        }
        // Failure path: decoded buffer must also be zeroed when writing fails.
        failedCaptured <- Ref.of[IO, List[(Array[Byte], List[Byte])]](Nil)
        failedOutcome <- KeyStoreMaterializer
          .resource[IO](connection(security), Some(base))(using
            Async[IO],
            capturingFiles(failedCaptured, failSetPerms = true)
          )
          .use(IO.pure)
        failedSeen <- failedCaptured.get
      } yield {
        assert(failedOutcome.isLeft, s"expected write failure, got $failedOutcome")
        assertEquals(failedSeen.size, 1)
        assert(
          failedSeen.head._1.forall(_ == 0.toByte),
          "decoded keystore buffer was not zeroed after write failure"
        )
      }
    }
  }
}
