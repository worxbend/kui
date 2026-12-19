package kui.message.application

import java.nio.charset.StandardCharsets

import cats.Monad
import cats.syntax.all.*

import kui.kernel.serde.{SerdeName, Target}
import kui.kernel.{ClusterId, TopicName}
import kui.message.domain.ports.SerdeSource
import kui.message.domain.{DecodedRecord, RenderedHeader}

/** Decodes both halves of a raw Kafka record, renders its headers, assembles decode errors, and applies
  * ADR-023 post-decode masking in one place.
  *
  * Both [[BrowseUseCase]] and [[TrackUseCase]] delegate here so that the security-critical decode + mask
  * boundary, `absent`-flag preservation, and UTF-8 header rendering cannot drift apart across read paths.
  */
private[application] object RecordDecoder {

  def decode[F[_]: Monad](
      serdes: SerdeSource[F],
      cluster: ClusterId,
      topic: TopicName,
      keySerde: Option[SerdeName],
      valueSerde: Option[SerdeName],
      raw: RawRecord,
      mask: RecordMask
  ): F[DecodedRecord] =
    for {
      key <- serdes.decodeWithError(cluster, topic, Target.Key, keySerde, raw.key)
      value <- serdes.decodeWithError(cluster, topic, Target.Value, valueSerde, raw.value)
    } yield mask(
      DecodedRecord(
        partition = raw.partition,
        offset = raw.offset,
        timestamp = raw.timestamp,
        timestampType = raw.timestampType,
        key = key._1.copy(absent = raw.key.isEmpty),
        value = value._1.copy(absent = raw.value.isEmpty),
        headers = raw.headers.map(renderHeader),
        keySize = raw.keySize,
        valueSize = raw.valueSize,
        headersSize = raw.headersSize,
        decodeErrors = List(key._2, value._2).flatten
      )
    )

  /** A header's bytes as text.
    *
    * UTF-8 with replacement, never an exception: a header nobody can read is still a header worth showing
    * beside the record, and a browse that failed on one would fail on every record of a topic whose producer
    * writes a binary trace id.
    */
  def renderHeader(header: RawHeader): RenderedHeader =
    RenderedHeader(header.key, header.value.fold("")(new String(_, StandardCharsets.UTF_8)))
}
