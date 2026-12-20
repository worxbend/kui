package kui.message.domain

import java.time.Instant

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.serde.{PayloadKind, SerdeName}
import kui.kernel.{Offset, PartitionId}

final class DecodedRecordSuite extends ScalaCheckSuite {

  private val extremeInstantGen: Gen[Instant] = Gen.oneOf(
    Gen.const(Instant.MIN),
    Gen.const(Instant.ofEpochSecond(Long.MinValue / 1000L - 1L)),
    Gen.const(Instant.EPOCH.minusSeconds(1)),
    Gen.const(Instant.EPOCH),
    Gen.const(Instant.EPOCH.plusNanos(1)),
    Gen.const(Instant.parse("2026-09-01T00:00:00Z")),
    Gen.const(Instant.ofEpochSecond(Long.MaxValue / 1000L + 1L)),
    Gen.const(Instant.MAX),
    MessageGenerators.instant
  )

  private val orderingRecordGen: Gen[DecodedRecord] =
    for {
      base <- MessageGenerators.decodedRecord
      ts <- extremeInstantGen
      p <- Gen.oneOf(Gen.chooseNum(0, 2).map(PartitionId.unsafe), MessageGenerators.partitionId)
      off <- Gen.oneOf(Gen.chooseNum(0L, 3L).map(Offset.unsafe), MessageGenerators.offset)
    } yield base.copy(timestamp = ts, partition = p, offset = off)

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

  property("orderingIsReflexive") {
    val ord = summon[Ordering[DecodedRecord]]
    forAll(orderingRecordGen) { a =>
      assertEquals(ord.compare(a, a), 0)
    }
  }

  property("orderingIsAntisymmetric") {
    val ord = summon[Ordering[DecodedRecord]]
    forAll(orderingRecordGen, orderingRecordGen) { (a, b) =>
      assertEquals(math.signum(ord.compare(a, b)), -math.signum(ord.compare(b, a)))
    }
  }

  property("orderingIsTransitive") {
    val ord = summon[Ordering[DecodedRecord]]
    forAll(orderingRecordGen, orderingRecordGen, orderingRecordGen) { (a, b, c) =>
      val ordered = List(a, b, c).sorted
      val x = ordered(0)
      val y = ordered(1)
      val z = ordered(2)
      assert(ord.lteq(x, y))
      assert(ord.lteq(y, z))
      assert(ord.lteq(x, z))
    }
  }

  property("orderingAgreesWithTimestampPartitionOffsetTupleAndSortsIdempotently") {
    val ord = summon[Ordering[DecodedRecord]]
    val tupleOrd = summon[Ordering[(Instant, Int, Long)]]
    forAll(Gen.listOfN(12, orderingRecordGen)) { records =>
      val sorted = records.sorted
      assertEquals(sorted.sorted, sorted)
      assertEquals(sorted.size, records.size)
      sorted.zip(sorted.drop(1)).foreach { case (left, right) =>
        assert(ord.lteq(left, right))
        val expected = tupleOrd.compare(
          (left.timestamp, left.partition.value, left.offset.value),
          (right.timestamp, right.partition.value, right.offset.value)
        )
        assertEquals(math.signum(ord.compare(left, right)), math.signum(expected))
      }
    }
  }

  test("serialisedSizeClampsNegativeSentinelsToZeroAndAvoidsIntOverflow") {
    val base = recordAt(Instant.EPOCH)
    val negativeSentinels = base.copy(keySize = -1, valueSize = -1, headersSize = -1)
    val extremeNegatives = base.copy(keySize = Int.MinValue, valueSize = -1, headersSize = -42)
    val mixed = base.copy(keySize = -1, valueSize = 128, headersSize = -1)
    val maxSizes = base.copy(keySize = Int.MaxValue, valueSize = Int.MaxValue, headersSize = Int.MaxValue)

    assertEquals(negativeSentinels.serialisedSize, 0L)
    assertEquals(extremeNegatives.serialisedSize, 0L)
    assertEquals(mixed.serialisedSize, 128L)
    assertEquals(maxSizes.serialisedSize, 3L * Int.MaxValue.toLong)
  }

  property("serialisedSizeIsAlwaysNonNegativeAndMatchesClampedComponentSum") {
    val sizeGen = Gen.oneOf(
      Gen.const(Int.MinValue),
      Gen.const(-1),
      Gen.const(0),
      Gen.const(Int.MaxValue),
      Gen.chooseNum(-10, 10_000)
    )
    forAll(sizeGen, sizeGen, sizeGen) { (keySize, valueSize, headersSize) =>
      val rec = recordAt(Instant.EPOCH).copy(
        keySize = keySize,
        valueSize = valueSize,
        headersSize = headersSize
      )
      val expected =
        math.max(0, keySize).toLong + math.max(0, valueSize).toLong + math.max(0, headersSize).toLong
      assert(rec.serialisedSize >= 0L, s"serialisedSize was negative: ${rec.serialisedSize}")
      assertEquals(rec.serialisedSize, expected)
    }
  }
}
