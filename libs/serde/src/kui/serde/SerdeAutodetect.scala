package kui.serde

import cats.effect.Sync
import cats.syntax.all.*

import kui.kernel.TopicName

/** Which serde to try for a payload nobody configured.
  *
  * Ranking, not guessing. Every candidate is asked two questions and both must be yes:
  *
  *   1. **Would you be chosen for this topic at all?** — `canDeserialize`, which is the question a
  *      Schema-Registry serde answers with a lookup and a pure codec answers with `true`.
  *   2. **Are these bytes yours?** — [[SampleDetector.claims]], and then an actual decode of the sample, so
  *      that a serde which claims a payload it cannot in fact read is dropped rather than recommended.
  *
  * The result is in candidate order, which for the built-ins is `BuiltinSerdes.all`. It is a pure function of
  * the sample and the candidate list, and the suite pins that: a picker whose order changes between two
  * refreshes of the same page is a picker a user stops trusting, and then stops using.
  *
  * An empty result means nobody claims the payload. That is not a failure — it is how the fallback becomes
  * the answer, which is the terminal case the whole resolution order is built around.
  */
object SerdeAutodetect {

  private enum ProbeMatch {
    case Rejected
    case ByTopic
    case BySample(result: DeserializeResult)
  }

  /** @param sample
    *   one record's payload, usually the first of a page. `None` when there is no record to look at yet — an
    *   empty topic, or a picker opened before anything was fetched — in which case the ranking falls back to
    *   each serde's topic-level `preferable`, which for the pure codecs is nobody and for a Schema-Registry
    *   serde is "yes, this topic has a subject".
    */
  def rank[F[_]: Sync](
      candidates: List[Serde[F]],
      topic: TopicName,
      target: Target,
      sample: Option[Array[Byte]]
  ): F[List[SerdeName]] =
    candidates
      .traverse(serde =>
        probe(serde, topic, target, sample).map {
          case ProbeMatch.Rejected => None
          case ProbeMatch.ByTopic | ProbeMatch.BySample(_) => Some(serde.name)
        }
      )
      .map(_.flatten)

  /** Short-circuiting variant of [[rank]] for callers that only need the winning serde.
    *
    * Stops at the first candidate that accepts the topic and (when `sample` is present) decodes the sample,
    * returning both the winning serde and its already-verified [[DeserializeResult]] so callers do not have
    * to decode the sample a second time. When `sample` is `None`, the returned `Option[DeserializeResult]` is
    * `None`.
    */
  def detectFirst[F[_]: Sync](
      candidates: List[Serde[F]],
      topic: TopicName,
      target: Target,
      sample: Option[Array[Byte]]
  ): F[Option[(Serde[F], Option[DeserializeResult])]] =
    Sync[F].tailRecM(candidates) {
      case Nil => Right(none[(Serde[F], Option[DeserializeResult])]).pure[F]
      case serde :: tail =>
        probe(serde, topic, target, sample).map {
          case ProbeMatch.Rejected => Left(tail)
          case ProbeMatch.ByTopic => Right(Some((serde, None)))
          case ProbeMatch.BySample(result) => Right(Some((serde, Some(result))))
        }
    }

  private def probe[F[_]: Sync](
      serde: Serde[F],
      topic: TopicName,
      target: Target,
      sample: Option[Array[Byte]]
  ): F[ProbeMatch] =
    Sync[F]
      .defer(serde.canDeserialize(topic, target))
      .flatMap {
        case false => Sync[F].pure(ProbeMatch.Rejected)
        case true =>
          sample match {
            case None => probeByTopic(serde, topic, target)
            case Some(bytes) => probeBySample(serde, topic, target, bytes)
          }
      }
      .handleError(_ => ProbeMatch.Rejected)

  private def probeByTopic[F[_]: Sync](
      serde: Serde[F],
      topic: TopicName,
      target: Target
  ): F[ProbeMatch] =
    Sync[F]
      .defer(serde.preferable(topic, target))
      .map(yes => if yes then ProbeMatch.ByTopic else ProbeMatch.Rejected)

  private def probeBySample[F[_]: Sync](
      serde: Serde[F],
      topic: TopicName,
      target: Target,
      bytes: Array[Byte]
  ): F[ProbeMatch] =
    serde match {
      case detector: SampleDetector =>
        Sync[F].delay(detector.claims(bytes)).flatMap {
          case true =>
            decodeSample(serde, topic, target, bytes).map {
              case Some(result) => ProbeMatch.BySample(result)
              case None => ProbeMatch.Rejected
            }
          case false => Sync[F].pure(ProbeMatch.Rejected)
        }
      // A serde that cannot inspect sample bytes is never auto-detected from a sample. `Base64` and `Hex`
      // extend `SimpleSerde` and return `false` from `claims` for the same reason: they render any payload,
      // so a rule that ranked whatever decodes successfully would rank them for everything and rank them
      // first for nothing anyone wanted.
      case _ => Sync[F].pure(ProbeMatch.Rejected)
    }

  /** The claim, verified. `claims` is a cheap look at the bytes; this is the decode itself, and the two can
    * disagree — a JSON payload that starts with `{` but fails to parse or exceeds a nesting limit, say. Where
    * they disagree the decode wins, because it is the thing that will actually run.
    *
    * It goes through `Deserializers.attempt` like every other decode in KUI, which is why this function needs
    * `Sync` rather than the `Monad` the task spec named: a third-party serde that throws while being probed
    * would otherwise take down the picker, and a picker is exactly where an unfamiliar serde is first met.
    */
  private def decodeSample[F[_]: Sync](
      serde: Serde[F],
      topic: TopicName,
      target: Target,
      bytes: Array[Byte]
  ): F[Option[DeserializeResult]] =
    Sync[F]
      .defer(serde.deserializer(topic, target))
      .flatMap(d => Deserializers.attempt(d, Nil, Some(bytes)))
      .map(_.toOption)
}
