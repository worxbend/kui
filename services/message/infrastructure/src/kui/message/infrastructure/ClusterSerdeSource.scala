package kui.message.infrastructure

import scala.annotation.unused

import cats.Functor
import cats.effect.kernel.Sync
import cats.syntax.all.*
import io.circe.Json

import kui.kernel.error.{ApplicationError, InfrastructureError, KuiError}
import kui.kernel.serde.{PayloadKind, SerdeName, SerdeUse, Target}
import kui.kernel.{ClusterId, TopicName}
import kui.message.domain.ports.{SerdeChoice, SerdeSource}
import kui.message.domain.{DecodeError, Decoded}
import kui.serde.{
  ClusterSerdes,
  DeserializeResult,
  Deserializers,
  RawHeader as SerdeHeader,
  Serde,
  SerdeAutodetect,
  SerdeMetrics,
  SerializeFailure,
  SerializeFailureReason
}

/** `libs/serde` behind the message domain's `SerdeSource` port.
  *
  * ==Why this module and not the use case==
  *
  * The domain states decoding as a port precisely so that it can say "a decode never fails a browse" without
  * naming a serde library. This is the file where that promise is kept, and it is kept by never returning a
  * failure at all from [[decode]]: every path ends in a [[Decoded]], and the reason the intended serde did
  * not work travels beside it as a `Some(cause)` that the record carries to the screen.
  *
  * ==How a serde is chosen when the caller names none==
  *
  * Auto-detection first, then the configured resolution order. That order matters for the seeded quickstart
  * and for every real cluster like it: `orders.v1` holds JSON and must render as JSON so the table view can
  * flatten it, while `audit.log.raw` holds plain log lines that no JSON parser will accept — and both have to
  * work on the same screen with nobody configuring anything. Auto-detection asks each serde whether *these
  * bytes* are its own, which answers both questions from the record rather than from a setting.
  *
  * A cluster that has no serdes built — one this deployment does not configure — is not an error either. Its
  * records decode through the fallback, which is the terminal case the whole resolution order is built
  * around.
  */
final class ClusterSerdeSource[F[_]](
    serdes: Map[ClusterId, ClusterSerdes[F]],
    metrics: SerdeMetrics[F]
)(using sync: Sync[F])
    extends SerdeSource[F] {

  def this(serdes: Map[ClusterId, ClusterSerdes[F]])(using sync: Sync[F]) =
    this(serdes, SerdeMetrics.noop[F](using sync))(using sync)

  def decode(
      cluster: ClusterId,
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName],
      bytes: Option[Array[Byte]]
  ): F[(Decoded, Option[String])] =
    decodeWithError(cluster, topic, target, requested, bytes).map((decoded, error) =>
      (decoded, error.map(_.cause))
    )

  override def decodeWithError(
      cluster: ClusterId,
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName],
      bytes: Option[Array[Byte]]
  )(using @unused F: Functor[F]): F[(Decoded, Option[DecodeError])] =
    serdes.get(cluster) match {
      case None =>
        // No serdes for a cluster nobody configured. The browse cannot have reached here for an unknown
        // cluster — the profile source refuses it first — so this is the honest floor rather than a case
        // anyone should see, and it still produces a record instead of an exception.
        (Decoded.absent(SerdeName.Fallback), Option.empty[DecodeError]).pure[F]

      case Some(cluster) => decodeWith(cluster, topic, target, requested, bytes)
    }

  private def decodeWith(
      serdes: ClusterSerdes[F],
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName],
      bytes: Option[Array[Byte]]
  ): F[(Decoded, Option[DecodeError])] =
    // Asked *before* a serde is chosen, and through the effectful member rather than the startup snapshot:
    // this is the call that gives a configured serde which was down a chance to come back, so the choice
    // below already sees a registry that has recovered and the note is not about one that has.
    skippedChoice(serdes, topic, target, requested).flatMap { unusable =>
      decodeChosen(serdes, topic, target, requested, bytes, unusable)
    }

  /** The configured serde this decode is about to go around, if any.
    *
    * Only when the caller did not name a serde. An explicit choice that cannot be honoured is already refused
    * by `resolve` with its own message, and reporting both would say the same thing twice.
    */
  private def skippedChoice(
      serdes: ClusterSerdes[F],
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName]
  ): F[Option[(SerdeName, String)]] =
    if requested.isDefined then Option.empty[(SerdeName, String)].pure[F]
    else serdes.unavailableChoiceF(topic, target)

  private def decodeChosen(
      serdes: ClusterSerdes[F],
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName],
      bytes: Option[Array[Byte]],
      unusable: Option[(SerdeName, String)]
  ): F[(Decoded, Option[DecodeError])] =
    chosen(serdes, topic, target, requested, bytes).flatMap {
      case Left(refusal) =>
        // The caller named a serde this cluster cannot use. The record is still shown — through the
        // fallback — and the refusal is what the row's marker says, attributed to the requested serde so the
        // user learns their choice was not honoured instead of reading a screen of mojibake and blaming the
        // data.
        val attributed = requested.getOrElse(serdes.fallback.name)
        record(requested.traverse_(metrics.deserializeFailed(_, target, topic))) >>
          fallbackOnly(serdes, topic, target, bytes).map((decoded, _) =>
            (decoded, Some(DecodeError(target, attributed, refusal.message)))
          )

      case Right((serde, Some(result))) =>
        // Auto-detection already verified and decoded this payload via `SerdeAutodetect.detectFirst`, so
        // reuse the verified result directly instead of decoding the bytes a second time.
        val skipped = skippedError(unusable, target, serde.name)
        (rendered(result, serde.name, absent = bytes.isEmpty), skipped).pure[F]

      case Right((serde, None)) =>
        // Never a note about the serde that did the decoding. The two reads above are separate, so a
        // registry that recovers between them can be both "could not be used" and the serde that was used;
        // the second is the truth.
        val skipped = skippedError(unusable, target, serde.name)
        sync.defer(serde.deserializer(topic, target)).attempt.flatMap {
          case Left(failure) =>
            record(metrics.deserializeFailed(serde.name, target, topic)) >>
              fallbackOnly(serdes, topic, target, bytes).map((decoded, _) =>
                (
                  decoded,
                  skipped.orElse(Some(DecodeError(target, serde.name, classNameOnly(failure))))
                )
              )

          case Right(primary) =>
            for {
              fallback <- serdes.fallback.deserializer(topic, target)
              outcome <- Deserializers.withFallback(primary, fallback, Nil, bytes)
              _ <- outcome match {
                case (_, Some(_)) => record(metrics.deserializeFailed(serde.name, target, topic))
                case (_, None) => sync.unit
              }
            } yield outcome match {
              case (result, None) => (rendered(result, serde.name, absent = bytes.isEmpty), skipped)
              // The text on the record is the fallback's, so the serde named on it is the fallback's too:
              // `serde` answers "what produced this text?", and the failure beside it answers "what did I
              // configure wrongly?" — attributing to the unavailable or failed serde, never the fallback.
              //
              // `skipped` wins over the fallback's own complaint when both are present, and that ordering is
              // the whole point of it: "the SchemaRegistry serde is configured for this topic and could not
              // be used - the registry could not be reached" names the thing an operator can fix, while "the
              // payload is not valid UTF-8" describes the consequence and points at the data.
              case (result, Some(failure)) =>
                (
                  rendered(result, serdes.fallback.name, absent = bytes.isEmpty),
                  skipped.orElse(Some(DecodeError(target, failure.serde, failure.cause)))
                )
            }
        }
    }

  private def skippedError(
      unusable: Option[(SerdeName, String)],
      target: Target,
      used: SerdeName
  ): Option[DecodeError] =
    unusable.collect {
      case (name, reason) if name != used =>
        DecodeError(
          target,
          name,
          s"the ${name.value} serde is configured for this topic and could not be used: ${reason}"
        )
    }

  /** A metric increment, best-effort: a counter that cannot record must never cost the record itself — a
    * decode never fails a browse, and that includes the bookkeeping about it.
    */
  private def record(increment: F[Unit]): F[Unit] = increment.handleError(_ => ())

  private def fallbackOnly(
      serdes: ClusterSerdes[F],
      topic: TopicName,
      target: Target,
      bytes: Option[Array[Byte]]
  ): F[(Decoded, Option[String])] =
    for {
      fallback <- serdes.fallback.deserializer(topic, target)
      outcome <- Deserializers.attempt(fallback, Nil, bytes)
    } yield (
      rendered(outcome.getOrElse(Deserializers.NullPayload), serdes.fallback.name, absent = bytes.isEmpty),
      None
    )

  /** Which serde reads this payload: the caller's choice, then the bytes' own claim (carrying its
    * already-verified decode result when `detectFirst` decoded the sample), then configuration.
    */
  private def chosen(
      serdes: ClusterSerdes[F],
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName],
      bytes: Option[Array[Byte]]
  ): F[Either[KuiError, (Serde[F], Option[DeserializeResult])]] =
    requested match {
      case Some(_) =>
        serdes.resolve(topic, target, requested).map(_.map(serde => (serde, none[DeserializeResult])))
      case None =>
        // The serdes as they are now, not the startup snapshot: a registry serde that was down when the
        // cluster was built and has since recovered is a candidate again.
        serdes.allF.flatMap { candidates =>
          SerdeAutodetect.detectFirst(candidates, topic, target, bytes).flatMap {
            case Some((detected, predecoded)) =>
              record(metrics.autodetected(detected.name))
                .as((detected, predecoded).asRight[KuiError])
            case None =>
              serdes.resolve(topic, target, None).map(_.map(serde => (serde, none[DeserializeResult])))
          }
        }
    }

  private def rendered(result: DeserializeResult, serde: SerdeName, absent: Boolean): Decoded =
    Decoded(
      text = result.text,
      kind = result.kind,
      serde = serde,
      properties = result.properties.map((key, value) => key -> asText(value)),
      absent = absent
    )

  /** A serde property as one line of text.
    *
    * A JSON string becomes its contents rather than a quoted literal, because a schema subject rendered as
    * `"orders.v1-value"` with the quotes visible is a value nobody can copy into another tool.
    */
  private def asText(value: Json): String = value.asString.getOrElse(value.noSpaces)

  /** An unexpected exception reduced to its simple class name alone, never echoing `getMessage` or leaking
    * upstream URLs, credentials, or internal anonymous-class FQCNs into a record or HTTP response.
    */
  private def classNameOnly(t: Throwable): String =
    Option(t.getClass.getSimpleName).filter(_.nonEmpty).getOrElse("Exception")

  def serialize(
      cluster: ClusterId,
      topic: TopicName,
      target: Target,
      requested: Option[SerdeName],
      properties: Map[String, String],
      text: Option[String]
  ): F[Either[KuiError, Option[Array[Byte]]]] =
    serdes.get(cluster) match {
      case None =>
        ApplicationError
          .Unsupported(s"no serdes are configured for cluster '${cluster.value}'")
          .asLeft[Option[Array[Byte]]]
          .pure[F]

      case Some(serdes) =>
        text match {
          // A tombstone: an absent value is a value, and it is written as `null` rather than as the
          // serialisation of an empty string, which would be an ordinary record with an empty payload.
          case None => Option.empty[Array[Byte]].asRight[KuiError].pure[F]
          case Some(input) =>
            // Unlike browsing, which degrades to a fallback serde with a DecodeError marker so an operator
            // can still inspect bytes, producing with no explicit serde override must never silently fall
            // through to Json/String when the topic's configured serde (e.g. SchemaRegistry) is down — doing
            // so would write unframed UTF-8 bytes into a schema-governed Kafka topic.
            val unavailable: F[Option[(SerdeName, String)]] =
              if requested.isEmpty then serdes.unavailableChoiceF(topic, target)
              else Option.empty[(SerdeName, String)].pure[F]

            unavailable.flatMap {
              case Some((name, reason)) =>
                record(metrics.serializeFailed(name, topic, SerializeFailureReason.Registry))
                  .as(InfrastructureError.SerdeUnavailable(name.value, reason).asLeft[Option[Array[Byte]]])
              case None =>
                serdes.resolve(topic, target, requested).flatMap {
                  case Left(error) => error.asLeft[Option[Array[Byte]]].pure[F]
                  case Right(serde) =>
                    sync
                      .defer(serde.serializer(topic, target, properties))
                      .flatMap(serializer => sync.defer(serializer.serialize(input, List.empty[SerdeHeader])))
                      .handleError(t => Left(SerializeFailure.encode(serde.name, classNameOnly(t))))
                      .flatMap {
                        case Right(bytes) => Some(bytes).asRight[KuiError].pure[F]
                        // Terminal, unlike a decode failure: bytes KUI could not encode would put a record
                        // in a topic that outlives the mistake.
                        case Left(failure) =>
                          record(metrics.serializeFailed(failure.serde, topic, failure.reason))
                            .as(failure.toKuiError.asLeft[Option[Array[Byte]]])
                      }
                }
            }
        }
    }

  def choices(
      cluster: ClusterId,
      topic: TopicName,
      target: Target,
      use: SerdeUse
  ): F[Either[KuiError, List[SerdeChoice]]] =
    serdes.get(cluster) match {
      case None => List.empty[SerdeChoice].asRight[KuiError].pure[F]
      case Some(serdes) =>
        serdes
          .suggest(topic, target, use)
          .map(rows =>
            rows
              .map(row =>
                SerdeChoice(
                  name = row.name,
                  description = row.description,
                  preferred = row.preferred,
                  available = row.available,
                  unavailableReason = row.unavailableReason
                )
              )
              .asRight[KuiError]
          )
    }
}

object ClusterSerdeSource {

  /** The kind an absent payload is reported as, so that a caller building one by hand agrees with this
    * adapter about what "nothing here" looks like.
    */
  val AbsentKind: PayloadKind = PayloadKind.Text
}
