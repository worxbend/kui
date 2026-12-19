package kui.message.application

import java.nio.charset.StandardCharsets
import java.time.Instant

import cats.Functor
import cats.effect.IO

import kui.kernel.error.KuiError
import kui.kernel.serde.{PayloadKind, SerdeName, SerdeUse, Target}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}
import kui.message.domain.ports.{SerdeChoice, SerdeSource}
import kui.message.domain.{DecodeError, Decoded, RenderedHeader, TimestampType}
import kui.testkit.KuiIOSuite

final class RecordDecoderSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val topic: TopicName = TopicName.unsafe("orders")

  private def rawRecord(
      key: Option[Array[Byte]],
      value: Option[Array[Byte]],
      headers: List[RawHeader]
  ): RawRecord =
    RawRecord(
      partition = PartitionId.unsafe(2),
      offset = Offset.unsafe(42L),
      timestamp = Instant.parse("2026-09-06T10:00:00Z"),
      timestampType = TimestampType.CreateTime,
      key = key,
      value = value,
      headers = headers,
      keySize = key.fold(0)(_.length),
      valueSize = value.fold(0)(_.length),
      headersSize = headers.map(h => h.key.length + h.value.fold(0)(_.length)).sum
    )

  private def stubSerdes(
      keyResult: (Decoded, Option[DecodeError]),
      valueResult: (Decoded, Option[DecodeError])
  ): SerdeSource[IO] =
    new SerdeSource[IO] {
      def decode(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          bytes: Option[Array[Byte]]
      ): IO[(Decoded, Option[String])] =
        decodeWithError(cluster, topic, target, requested, bytes).map((d, e) => (d, e.map(_.cause)))

      override def decodeWithError(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          bytes: Option[Array[Byte]]
      )(using F: Functor[IO]): IO[(Decoded, Option[DecodeError])] =
        IO.pure(target match {
          case Target.Key => keyResult
          case Target.Value => valueResult
        })

      def serialize(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          properties: Map[String, String],
          text: Option[String]
      ): IO[Either[KuiError, Option[Array[Byte]]]] = IO.pure(Right(None))

      def choices(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          use: SerdeUse
      ): IO[Either[KuiError, List[SerdeChoice]]] = IO.pure(Right(Nil))
    }

  test(
    "decode preserves absent flags distinctly from present empty byte arrays, assembles errors, and masks"
  ) {
    val keyErr = DecodeError(Target.Key, SerdeName.Json, "bad key")
    val valErr = DecodeError(Target.Value, SerdeName.Json, "bad value")
    // Deliberately report opposite `absent` flags from the serde to verify RecordDecoder enforces raw truth.
    val serdes = stubSerdes(
      keyResult = (Decoded("", PayloadKind.Text, SerdeName.String, Map.empty, absent = true), Some(keyErr)),
      valueResult =
        (Decoded("secret", PayloadKind.Text, SerdeName.String, Map.empty, absent = false), Some(valErr))
    )

    val raw = rawRecord(
      key = Some(Array.emptyByteArray),
      value = None,
      headers = List(
        RawHeader("trace-id", Some("abc-123".getBytes(StandardCharsets.UTF_8))),
        RawHeader("empty-header", None),
        RawHeader("binary", Some(Array(0xc3.toByte, 0x28.toByte)))
      )
    )

    val mask: RecordMask = record =>
      record.copy(
        value = record.value.copy(text = "***"),
        headers = record.headers.map(h => if h.key == "trace-id" then h.copy(value = "***") else h)
      )

    RecordDecoder
      .decode[IO](serdes, cluster, topic, Some(SerdeName.String), Some(SerdeName.Json), raw, mask)
      .map { decoded =>
        assertEquals(decoded.partition, raw.partition)
        assertEquals(decoded.offset, raw.offset)
        assertEquals(decoded.key.absent, false, "present zero-byte key must not be marked absent")
        assertEquals(decoded.value.absent, true, "tombstone value must be marked absent")
        assertEquals(decoded.value.text, "***", "ADR-023 mask must run after decode")
        assertEquals(decoded.decodeErrors, List(keyErr, valErr))
        assertEquals(decoded.headers.head, RenderedHeader("trace-id", "***"))
        assertEquals(decoded.headers(1), RenderedHeader("empty-header", ""))
        assert(decoded.headers(2).value.contains("\uFFFD"), clue = decoded.headers(2).value)
      }
  }

  test("BrowseUseCase.render delegates identically to RecordDecoder.renderHeader") {
    val present = RawHeader("h1", Some("hello".getBytes(StandardCharsets.UTF_8)))
    val absent = RawHeader("h2", None)
    assertEquals(BrowseUseCase.render(present), RecordDecoder.renderHeader(present))
    assertEquals(BrowseUseCase.render(absent), RecordDecoder.renderHeader(absent))
  }
}
