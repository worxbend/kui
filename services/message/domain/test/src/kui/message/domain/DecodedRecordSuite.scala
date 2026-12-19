package kui.message.domain

import java.time.Instant

import munit.FunSuite

import kui.kernel.serde.{PayloadKind, SerdeName}
import kui.kernel.{Offset, PartitionId}

final class DecodedRecordSuite extends FunSuite {

  private def recordAt(timestamp: Instant, partition: Int = 0, offset: Long = 0L): DecodedRecord =
    DecodedRecord(
      partition = PartitionId.unsafe(partition),
      offset = Offset.unsafe(offset),
      timestamp = timestamp,
      timestampType = TimestampType.CreateTime,
      key = Decoded.absent(SerdeName.String),
      value = Decoded("payload", PayloadKind.Text, SerdeName.String, Map.empty),
      headers = Nil,
      keySize = 0,
      valueSize = 7,
      headersSize = 0,
      decodeErrors = Nil
    )

  test("orderingIsTotalAcrossExtremeInstantsAndNeverThrowsArithmeticException") {
    val ord = summon[Ordering[DecodedRecord]]
    val instants = List(
      Instant.MIN,
      Instant.ofEpochSecond(Long.MinValue / 1000L - 1L),
      Instant.EPOCH.minusSeconds(1),
      Instant.EPOCH,
      Instant.EPOCH.plusNanos(1),
      Instant.parse("2026-09-01T00:00:00Z"),
      Instant.ofEpochSecond(Long.MaxValue / 1000L + 1L),
      Instant.MAX
    )
    val records = instants.map(recordAt(_))

    // Sorting reversed order must succeed and match the chronological sequence.
    assertEquals(records.reverse.sorted, records)

    // Reflexivity, antisymmetry, and transitivity across every triple.
    records.foreach(a => assertEquals(ord.compare(a, a), 0))
    for {
      i <- records.indices
      j <- records.indices
    } {
      val cmp = ord.compare(records(i), records(j))
      assertEquals(math.signum(cmp), math.signum(i.compareTo(j)))
      assertEquals(math.signum(ord.compare(records(j), records(i))), -math.signum(cmp))
    }
  }

  test("orderingBreaksTimestampTiesByPartitionThenOffset") {
    val t = Instant.parse("2026-09-01T12:00:00Z")
    val p0o0 = recordAt(t, partition = 0, offset = 0L)
    val p0o1 = recordAt(t, partition = 0, offset = 1L)
    val p1o0 = recordAt(t, partition = 1, offset = 0L)

    assertEquals(List(p1o0, p0o1, p0o0).sorted, List(p0o0, p0o1, p1o0))
  }
}
