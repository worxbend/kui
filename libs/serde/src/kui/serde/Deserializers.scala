package kui.serde

import cats.effect.Sync
import cats.syntax.all.*

/** The one place a `Deserializer[F]` is actually run.
  *
  * Nothing else in KUI calls `deserialize` directly, and that is a rule rather than a convention: this object
  * is what turns every way a decode can go wrong into a `DeserializeFailure` attached to one record, instead
  * of an exception that ends a page.
  *
  * A third-party serde that throws is not a hypothetical. It is the ordinary failure mode of a decoder handed
  * bytes of the wrong shape — Avro's own reader throws `ArrayIndexOutOfBoundsException` on a truncated
  * payload, not a checked error — and a stream that propagated it would stop on the first odd record in a
  * topic of ten thousand good ones.
  */
object Deserializers {

  /** The text a record with no payload decodes to.
    *
    * A tombstone is a record. It has a key, a timestamp, an offset and a meaning ("this key is deleted"), and
    * the browse screen has to show it as a row. Handing `null` to a deserializer to find that out would make
    * every serde responsible for the same null check, and the first one to forget it would throw.
    */
  val NullPayload: DeserializeResult = DeserializeResult.text("")

  /** Runs a deserializer and converts **both** a returned `Left` and a thrown exception into a
    * `DeserializeFailure`.
    *
    * The failure's `cause` for an unexpected exception is only its simple class name — never its message or
    * stack trace, which could travel to the browser on the record and expose upstream URLs, credentials, or
    * server-side file paths on a user's screen.
    */
  def attempt[F[_]: Sync](
      d: Deserializer[F],
      headers: List[RawHeader],
      bytes: Option[Array[Byte]]
  ): F[Either[DeserializeFailure, DeserializeResult]] =
    bytes match {
      case None => Sync[F].pure(Right(NullPayload))
      case Some(payload) =>
        // Security (SEC-01): explicitly catch StackOverflowError alongside NonFatal errors because
        // Cats Effect's `handleError` excludes JVM VirtualMachineError, allowing a single malformed
        // deeply-nested record to fatally crash the IORuntime fiber pool.
        Sync[F]
          .defer {
            try d.deserialize(headers, payload)
            catch {
              case e: StackOverflowError =>
                Sync[F].pure(Left(DeserializeFailure(d.serde, exceptionName(e))))
            }
          }
          .handleError(t => Left(DeserializeFailure(d.serde, exceptionName(t))))
    }

  /** [[attempt]], then the fallback when it failed.
    *
    * Returns the failure alongside the fallback's result rather than instead of it: the caller needs both,
    * because the record is rendered from the text and the row's marker is drawn from the failure
    * (`deserializeErrors[]`, ADR-035).
    *
    * This function has no failure path at all, and that is its entire contract. If `fallback` is
    * `FallbackSerde`'s — and the resolution order guarantees it is — then the second `attempt` cannot fail
    * either, and the `getOrElse` below is unreachable. It is written anyway, because "unreachable given a
    * precondition someone else maintains" is exactly the code that is reached eighteen months later.
    */
  def withFallback[F[_]: Sync](
      primary: Deserializer[F],
      fallback: Deserializer[F],
      headers: List[RawHeader],
      bytes: Option[Array[Byte]]
  ): F[(DeserializeResult, Option[DeserializeFailure])] =
    attempt(primary, headers, bytes).flatMap {
      case Right(result) => Sync[F].pure((result, None))
      case Left(failure) =>
        attempt(fallback, headers, bytes).map { fallen =>
          (fallen.getOrElse(NullPayload), Some(failure))
        }
    }

  /** An unexpected exception reduced to its simple class name alone, never echoing `getMessage` or leaking
    * internal anonymous-class FQCNs.
    */
  private[serde] def exceptionName(t: Throwable): String =
    Option(t.getClass.getSimpleName).filter(_.nonEmpty).getOrElse("Exception")
}
