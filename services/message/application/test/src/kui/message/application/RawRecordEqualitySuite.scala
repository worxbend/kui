package kui.message.application

import java.nio.charset.StandardCharsets
import java.time.Instant

import munit.FunSuite

import kui.kernel.{Offset, PartitionId, TopicName}
import kui.message.application.produce.RawProducerRecord
import kui.message.domain.TimestampType

final class RawRecordEqualitySuite extends FunSuite {

  private val at: Instant = Instant.parse("2026-09-06T10:00:00Z")
  private val topic: TopicName = TopicName.unsafe("orders.v1")
  private val p0: PartitionId = PartitionId.unsafe(0)
  private val o1: Offset = Offset.unsafe(1L)

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  test("RawHeader obeys value-equality and hashCode laws and provides CanEqual") {
    val _ = summon[CanEqual[RawHeader, RawHeader]]
    val a = RawHeader("trace", Some(bytes("abc")))
    val b = RawHeader("trace", Some(bytes("abc")))
    val c = RawHeader("trace", Some(bytes("abc")))
    val differentValue = RawHeader("trace", Some(bytes("abd")))
    val differentKey = RawHeader("other", Some(bytes("abc")))
    val absent = RawHeader("trace", None)
    val empty = RawHeader("trace", Some(Array.emptyByteArray))
    val empty2 = RawHeader("trace", Some(Array.emptyByteArray))

    assertEquals(a, a)
    assertEquals(a, b)
    assertEquals(b, a)
    assertEquals(b, c)
    assertEquals(a, c)
    assertEquals(a.hashCode(), b.hashCode())

    assertNotEquals(a, differentValue)
    assertNotEquals(a, differentKey)
    assertNotEquals(absent, empty)
    assertEquals(empty, empty2)
    assertEquals(empty.hashCode(), empty2.hashCode())
    assertEquals(absent, RawHeader("trace", None))
    assertEquals(absent.hashCode(), RawHeader("trace", None).hashCode())
    assertEquals(a.equals("not a header"), false)
  }

  test("RawRecord obeys value-equality and hashCode laws including None vs empty byte array") {
    val _ = summon[CanEqual[RawRecord, RawRecord]]

    def mk(key: Option[Array[Byte]], value: Option[Array[Byte]], headerVal: Option[Array[Byte]]): RawRecord =
      RawRecord(
        partition = p0,
        offset = o1,
        timestamp = at,
        timestampType = TimestampType.CreateTime,
        key = key,
        value = value,
        headers = List(RawHeader("h", headerVal)),
        keySize = key.fold(0)(_.length),
        valueSize = value.fold(0)(_.length),
        headersSize = headerVal.fold(0)(_.length)
      )

    val a = mk(Some(bytes("k1")), Some(bytes("v1")), Some(bytes("hv")))
    val b = mk(Some(bytes("k1")), Some(bytes("v1")), Some(bytes("hv")))
    val diffKey = mk(Some(bytes("k2")), Some(bytes("v1")), Some(bytes("hv")))
    val diffVal = mk(Some(bytes("k1")), Some(bytes("v2")), Some(bytes("hv")))
    val diffHeader = mk(Some(bytes("k1")), Some(bytes("v1")), Some(bytes("hw")))
    val tombstone = mk(Some(bytes("k1")), None, None)
    val emptyValue = mk(Some(bytes("k1")), Some(Array.emptyByteArray), None)
    val emptyValue2 = mk(Some(bytes("k1")), Some(Array.emptyByteArray), None)

    assertEquals(a, b)
    assertEquals(b, a)
    assertEquals(a.hashCode(), b.hashCode())

    assertNotEquals(a, diffKey)
    assertNotEquals(a, diffVal)
    assertNotEquals(a, diffHeader)
    assertNotEquals(tombstone, emptyValue)
    assertEquals(emptyValue, emptyValue2)
    assertEquals(emptyValue.hashCode(), emptyValue2.hashCode())
    assertEquals(a.equals("not a record"), false)
  }

  test("RawProducerRecord obeys value-equality and hashCode laws including None vs empty byte array") {
    val _ = summon[CanEqual[RawProducerRecord, RawProducerRecord]]

    def mk(
        key: Option[Array[Byte]],
        value: Option[Array[Byte]],
        headerVal: Option[Array[Byte]]
    ): RawProducerRecord =
      RawProducerRecord(
        topic = topic,
        partition = Some(p0),
        key = key,
        value = value,
        headers = List(RawHeader("h", headerVal)),
        timestamp = Some(at)
      )

    val a = mk(Some(bytes("k1")), Some(bytes("v1")), Some(bytes("hv")))
    val b = mk(Some(bytes("k1")), Some(bytes("v1")), Some(bytes("hv")))
    val diffKey = mk(Some(bytes("k2")), Some(bytes("v1")), Some(bytes("hv")))
    val diffVal = mk(Some(bytes("k1")), Some(bytes("v2")), Some(bytes("hv")))
    val diffHeader = mk(Some(bytes("k1")), Some(bytes("v1")), Some(bytes("hw")))
    val tombstone = mk(Some(bytes("k1")), None, None)
    val emptyValue = mk(Some(bytes("k1")), Some(Array.emptyByteArray), None)
    val emptyValue2 = mk(Some(bytes("k1")), Some(Array.emptyByteArray), None)

    assertEquals(a, b)
    assertEquals(b, a)
    assertEquals(a.hashCode(), b.hashCode())

    assertNotEquals(a, diffKey)
    assertNotEquals(a, diffVal)
    assertNotEquals(a, diffHeader)
    assertNotEquals(tombstone, emptyValue)
    assertEquals(emptyValue, emptyValue2)
    assertEquals(emptyValue.hashCode(), emptyValue2.hashCode())
    assertEquals(a.equals("not a producer record"), false)
  }

  test("RawRecord.serialisedSize clamps negative sizes to zero and avoids Int overflow") {
    val negativeSizes = RawRecord(
      partition = p0,
      offset = o1,
      timestamp = at,
      timestampType = TimestampType.CreateTime,
      key = None,
      value = None,
      headers = Nil,
      keySize = -1,
      valueSize = Int.MinValue,
      headersSize = -42
    )
    assertEquals(negativeSizes.serialisedSize, 0L)

    val maxSizes = negativeSizes.copy(
      keySize = Int.MaxValue,
      valueSize = Int.MaxValue,
      headersSize = Int.MaxValue
    )
    assertEquals(maxSizes.serialisedSize, 3L * Int.MaxValue.toLong)
  }

  test("RawRecord.saturatingAdd saturates at Long.MaxValue without wrapping negative") {
    assertEquals(RawRecord.saturatingAdd(10L, 25L), 35L)
    assertEquals(RawRecord.saturatingAdd(Long.MaxValue - 5L, 5L), Long.MaxValue)
    assertEquals(RawRecord.saturatingAdd(Long.MaxValue - 5L, 6L), Long.MaxValue)
    assertEquals(RawRecord.saturatingAdd(Long.MaxValue, 1L), Long.MaxValue)
  }
}
