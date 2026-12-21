package kui.kafka.auth

import java.util.Arrays

import cats.effect.syntax.all.*
import cats.effect.{Async, Resource}
import cats.syntax.all.*
import fs2.Stream
import fs2.io.file.{Files, Flag, Flags, Path, PosixPermissions}

import kui.kafka.auth.ClientPropertyRenderer.StoreRole
import kui.kernel.ClusterId
import kui.kernel.cluster.*
import kui.kernel.error.{InfrastructureError, KuiError}

/** Writes inline keystores to disk for exactly as long as a client needs them.
  *
  * Kafka's SSL engine takes a *path* for a JKS or PKCS12 store; there is no client property that carries
  * those bytes. So a store an operator pasted into their configuration has to become a file somewhere, and
  * the only two questions worth arguing about are where and for how long. The answers here are: in a
  * directory the process owner alone can read, and only while the `Resource` is open.
  *
  * A PEM store never reaches this object at all — Kafka has properties that carry PEM text directly, and
  * `ClientPropertyRenderer` uses them — so the common secure configuration writes no private key to any
  * filesystem.
  */
object KeyStoreMaterializer {

  /** `rwx------`: the process owner, and nobody else. */
  private val DirectoryPermissions: PosixPermissions =
    PosixPermissions.fromOctal("700").getOrElse(PosixPermissions())

  /** `rw-------`. A private key on a path a sidecar container can read is not a degraded mode, it is a
    * different product, so a filesystem that cannot express this fails the materialization rather than
    * falling back.
    */
  private val FilePermissions: PosixPermissions =
    PosixPermissions.fromOctal("600").getOrElse(PosixPermissions())

  /** How many zero bytes the wipe writes per chunk. Every file is overwritten once, end to end. */
  private val ZeroFillChunk: Int = 8192

  /** Materializes whichever of the connection's stores need a path, and returns the paths that
    * `ClientPropertyRenderer.render` takes as its `materialized` argument.
    *
    * The result is empty in the common case: a `StoreSource.FromPath` already has a file, a PEM store carries
    * its bytes in a property, and `TlsConfig.default` has no store at all.
    *
    * Failures are values, not exceptions. A store whose base64 does not decode is a `ValidationError` naming
    * the field and never the value; an unwritable or non-POSIX filesystem is an
    * `InfrastructureError.Unreachable` naming the directory it tried, because the operator's fix — mount a
    * writable tmpfs — is an infrastructure fix.
    */
  def resource[F[_]: {Async, Files}](
      connection: ClusterConnection,
      baseDirectory: Option[Path] = None
  ): Resource[F, Either[KuiError, Map[StoreRole, String]]] =
    Resource.suspend(Async[F].delay {
      decodeAll(connection.security.tlsConfig) match {
        case Left(error) => Resource.pure[F, Either[KuiError, Map[StoreRole, String]]](Left(error))
        case Right(Nil) => Resource.pure[F, Either[KuiError, Map[StoreRole, String]]](Right(Map.empty))
        case Right(stores) => write(connection.id, stores, baseDirectory)
      }
    })

  /** The directory name under the base directory.
    *
    * The cluster id is in the name so that an operator who finds a stray directory in a running container can
    * tell which cluster it belonged to; the random suffix is what keeps two clusters, or two restarts, from
    * sharing one — sharing would mean the first client's shutdown deleting the second client's truststore.
    */
  def directoryName(id: ClusterId, random: String): String =
    s"kui-kafka-auth-${id.value}-$random"

  // ------------------------------------------------------------------ decoding

  /** Which stores need a file, decoded, before any I/O happens.
    *
    * Decoding first means a malformed base64 fails without having created a directory, which is both tidier
    * and the reason the acceptance criterion about "no file is written" can hold.
    */
  private def decodeAll(
      tls: Option[TlsConfig]
  ): Either[KuiError, List[(StoreRole, Array[Byte])]] = {
    val candidates: List[(StoreRole, String, StoreSource, StoreType)] = tls.toList.flatMap { config =>
      config.truststore.toList.map(ref =>
        (StoreRole.TrustStore, "ssl.truststore.location", ref.source, ref.storeType)
      ) ++
        config.keystore.toList.map(ref =>
          (StoreRole.KeyStore, "ssl.keystore.location", ref.source, ref.storeType)
        )
    }

    val needed = candidates.collect {
      case (role, field, StoreSource.Inline(base64), storeType) if storeType != StoreType.Pem =>
        (role, field, base64)
    }

    needed
      .traverse { (role, field, base64) =>
        Base64Decoding.decodeBytes(base64, field).toValidatedNel.map(role -> _)
      }
      .toEither
      .leftMap(ClientPropertyRenderer.validationToInvariantViolation)
  }

  // ------------------------------------------------------------------ writing

  private def write[F[_]: {Async, Files}](
      id: ClusterId,
      stores: List[(StoreRole, Array[Byte])],
      baseDirectory: Option[Path]
  ): Resource[F, Either[KuiError, Map[StoreRole, String]]] =
    Resource.applyFull { poll =>
      // `createDirectory` runs uncancellably inside `applyFull`, so a directory that was created is always
      // paired with `cleanUp` — there is no window in which a cancellation leaves one behind, and `stores`
      // is zeroed before returning and never captured by the release closure.
      createDirectory(id, baseDirectory).attempt
        .flatMap {
          case Left(failure) =>
            Async[F].pure((unreachable(baseDirectory, failure), (_: Resource.ExitCase) => Async[F].unit))
          case Right(directory) =>
            val release: Resource.ExitCase => F[Unit] = _ => cleanUp(Right(directory))
            poll(
              stores.traverse { (role, bytes) =>
                val path = directory / fileNameFor(role)
                writeStore(path, bytes).as(role -> path.toString)
              }
            ).attempt
              .flatMap {
                case Right(paths) =>
                  Async[F].pure((Right(paths.toMap), release))
                // A store that failed half-way may already have left key material on disk. It is zeroed
                // and unlinked now rather than when the caller's scope closes; the release that runs later
                // finds no directory and does nothing, because `cleanUp` swallows its own failures.
                case Left(failure) =>
                  cleanUp(Right(directory))
                    .as((unreachable(Some(directory), failure), (_: Resource.ExitCase) => Async[F].unit))
              }
              .onCancel(cleanUp(Right(directory)))
        }
        .guarantee(zeroStores(stores))
    }

  private def zeroStores[F[_]: Async](stores: List[(StoreRole, Array[Byte])]): F[Unit] =
    Async[F].delay(stores.foreach((_, bytes) => Arrays.fill(bytes, 0.toByte)))

  private def fileNameFor(role: StoreRole): String = role match {
    case StoreRole.TrustStore => "truststore"
    case StoreRole.KeyStore => "keystore"
  }

  private def createDirectory[F[_]: {Async, Files}](
      id: ClusterId,
      baseDirectory: Option[Path]
  ): F[Path] =
    for {
      _ <- baseDirectory.traverse_(Files[F].createDirectories(_))
      directory <- Files[F].createTempDirectory(
        baseDirectory,
        directoryName(id, ""),
        Some(DirectoryPermissions)
      )
      _ <- Files[F]
        .setPosixPermissions(directory, DirectoryPermissions)
        .onError(_ => Files[F].deleteRecursively(directory).attempt.void)
    } yield directory

  private def writeStore[F[_]: {Async, Files}](path: Path, bytes: Array[Byte]): F[Unit] =
    Files[F].createFile(path, Some(FilePermissions)) >>
      Stream
        .chunk(fs2.Chunk.array(bytes))
        .through(Files[F].writeAll(path, Flags.Write))
        .compile
        .drain >>
      Files[F].setPosixPermissions(path, FilePermissions)

  /** Overwrites every file with zeroes and then deletes the directory.
    *
    * The overwrite is not a claim about forensic erasure on a copy-on-write filesystem; it is about the far
    * more likely case, which is a container image layer or a heap dump taken while the process is still
    * running. Zeroing costs a few milliseconds and removes the easy read.
    */
  private def cleanUp[F[_]: {Async, Files}](acquired: Either[Throwable, Path]): F[Unit] =
    acquired match {
      case Left(_) => Async[F].unit
      case Right(directory) =>
        val zeroAll = Files[F]
          .list(directory)
          .evalMap(file => Files[F].size(file).flatMap(zeroFill(file, _)).attempt.void)
          .compile
          .drain

        zeroAll.attempt.void.guarantee(Files[F].deleteRecursively(directory).attempt.void)
    }

  /** The flags the wipe opens a store with: write, and nothing else.
    *
    * Not `Flags.Write`. That one is `Write`, `Create` and `Truncate`, and truncating first would undo the
    * whole point of the wipe. The file would drop to zero bytes, its key blocks would go back to the
    * filesystem with the key still in them, and the zeroes would land on freshly allocated blocks.
    */
  private val WipeFlags: Flags = Flags(Flag.Write)

  /** Zeroes `size` bytes of `file` in place and flushes them to the device.
    *
    * The `force` matters as much as the flags. The directory is deleted right after this, and the kernel
    * usually drops the dirty pages of an unlinked file without ever writing them back, so an unflushed
    * overwrite would never reach the blocks it was meant to cover.
    */
  private def zeroFill[F[_]: {Async, Files}](file: Path, size: Long): F[Unit] =
    Files[F].writeCursor(file, WipeFlags).use { cursor =>
      cursor
        .writeAll(Stream.constant[F, Byte](0, ZeroFillChunk).take(size))
        .void
        .stream
        .compile
        .drain >> cursor.file.force(true)
    }

  private def unreachable(
      directory: Option[Path],
      failure: Throwable
  ): Either[KuiError, Map[StoreRole, String]] =
    Left(
      InfrastructureError.Unreachable(
        "keystore-materializer",
        s"could not write an inline keystore under " +
          s"${directory.fold("the JVM temporary directory")(_.toString)}: " +
          s"${failure.getClass.getSimpleName}: ${failure.getMessage}"
      )
    )
}
