package kui.message.contract

import java.util.Locale

import scala.collection.immutable.SortedSet

import cats.data.NonEmptySet
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import sttp.tapir.DecodeResult

import kui.contracts.KernelDecodeFailure
import kui.kernel.browse.{Direction, IsolationLevel, SeekMode}
import kui.kernel.{Offset, PartitionId}
import kui.message.contract.BrowseParams.given

/** That a seek written into a URL means the same thing on the stream endpoint and on the page endpoint, and
  * that a seek nobody meant is refused rather than reinterpreted.
  *
  * Runs on both platforms. The browser builds these query strings and the service parses them; a suite that
  * ran on only one of the two would be testing half a seam.
  */
final class BrowseParamsSuite extends ScalaCheckSuite {

  private val partitionGen: Gen[PartitionId] = Gen.chooseNum(0, 256).map(PartitionId.unsafe)
  private val offsetGen: Gen[Offset] = Gen.chooseNum(0L, Long.MaxValue).map(Offset.unsafe)
  private val nonEmptySeekModeGen: Gen[SeekMode] =
    Gen.oneOf(
      Gen.const(SeekMode.Beginning),
      Gen.const(SeekMode.Latest),
      offsetGen.map(SeekMode.AtOffset.apply),
      Gen.chooseNum(0L, Long.MaxValue).map(SeekMode.AtTimestamp.apply),
      Gen.nonEmptyMap(Gen.zip(partitionGen, offsetGen)).map(SeekMode.AtOffsets.apply)
    )
  private val partitionSetGen: Gen[Option[NonEmptySet[PartitionId]]] =
    Gen.option(
      Gen
        .nonEmptyListOf(partitionGen)
        .map(ps =>
          NonEmptySet.fromSetUnsafe(SortedSet.from(ps)(using BrowseParams.given_Order_PartitionId.toOrdering))
        )
    )

  private def seek(raw: String*): DecodeResult[SeekMode] =
    BrowseParams.seekModeCodec.decode(raw.toList)

  private def partitions(raw: String*): DecodeResult[Option[NonEmptySet[PartitionId]]] =
    BrowseParams.partitionsCodec.decode(raw.toList)

  private def partition(n: Int): PartitionId = PartitionId.unsafe(n)
  private def offset(n: Long): Offset = Offset.unsafe(n)

  private def roundTrips(mode: SeekMode): Unit = {
    val encoded = BrowseParams.seekModeCodec.encode(mode)
    assertEquals(BrowseParams.seekModeCodec.decode(encoded), DecodeResult.Value(mode), encoded.mkString("&"))
  }

  test("seekModeRoundTripsForEveryCase") {
    roundTrips(SeekMode.Beginning)
    roundTrips(SeekMode.Latest)
    roundTrips(SeekMode.AtOffset(offset(0L)))
    roundTrips(SeekMode.AtOffset(offset(41284L)))
    roundTrips(SeekMode.AtTimestamp(0L))
    roundTrips(SeekMode.AtTimestamp(1767225600000L))
    roundTrips(SeekMode.AtOffsets(Map(partition(0) -> offset(100L))))
    roundTrips(SeekMode.AtOffsets((0 until 200).map(n => partition(n) -> offset(n.toLong * 7)).toMap))
  }

  test("anEmptyPerPartitionSeekIsNotExpressibleOnTheWire") {
    // `AtOffsets(Map.empty)` is a value the kernel's ADT permits and the wire deliberately cannot carry: it
    // is a seek that names no partition, which is the same request as sending no seek at all. Encoding it
    // produces no parameter, and no parameter is `Missing` — the endpoint's default, not a silent
    // reinterpretation of an empty map as "everywhere".
    assertEquals(BrowseParams.seekModeCodec.encode(SeekMode.AtOffsets(Map.empty)), Nil)
    assertEquals(seek(), DecodeResult.Missing)
  }

  test("seekToParsesEachOfItsFiveForms") {
    assertEquals(seek("beginning"), DecodeResult.Value(SeekMode.Beginning))
    assertEquals(seek("latest"), DecodeResult.Value(SeekMode.Latest))
    assertEquals(seek("offset::41284"), DecodeResult.Value(SeekMode.AtOffset(offset(41284L))))
    assertEquals(seek("timestamp::1767225600000"), DecodeResult.Value(SeekMode.AtTimestamp(1767225600000L)))
    assertEquals(
      seek("0::100", "3::250"),
      DecodeResult.Value(SeekMode.AtOffsets(Map(partition(0) -> offset(100L), partition(3) -> offset(250L))))
    )
  }

  test("seekToIsCaseInsensitiveForWordAndPrefixedForms") {
    // A person types a URL by hand. Failing on a capital letter is a failure with nothing behind it.
    assertEquals(seek("BEGINNING"), DecodeResult.Value(SeekMode.Beginning))
    assertEquals(seek("Latest"), DecodeResult.Value(SeekMode.Latest))
    assertEquals(seek("OFFSET::41284"), DecodeResult.Value(SeekMode.AtOffset(offset(41284L))))
    assertEquals(seek("Offset::0"), DecodeResult.Value(SeekMode.AtOffset(offset(0L))))
    assertEquals(seek("TIMESTAMP::1767225600000"), DecodeResult.Value(SeekMode.AtTimestamp(1767225600000L)))
    assertEquals(seek("Timestamp::42"), DecodeResult.Value(SeekMode.AtTimestamp(42L)))
  }

  test("seekToRejectsBlankValuesAndMixedBlankListsAsErrorsRatherThanMissing") {
    // `?seekTo=` on an optional query param must decode as an explicit Error, never as Missing (which
    // ErrorInterceptor renders as "seekTo is required" even though the parameter is optional).
    List(
      List(""),
      List("   "),
      List("beginning", ""),
      List("", "beginning"),
      List("0::100", "   ")
    ).foreach { raw =>
      val requiredResult = BrowseParams.seekModeCodec.decode(raw)
      val optionalResult = BrowseParams.optionalSeekModeCodec.decode(raw)
      assert(requiredResult.isInstanceOf[DecodeResult.Error], s"expected Error for $raw, got $requiredResult")
      assert(optionalResult.isInstanceOf[DecodeResult.Error], s"expected Error for $raw, got $optionalResult")
    }
  }

  test("aPerPartitionSeekEncodesInPartitionOrder") {
    // The same seek must always produce the same query string: two URLs differing only in the order of a set
    // are two cache entries, two log lines and two things to compare by eye.
    val mode = SeekMode.AtOffsets(Map(partition(3) -> offset(250L), partition(0) -> offset(100L)))
    assertEquals(BrowseParams.seekModeCodec.encode(mode), List("0::100", "3::250"))
  }

  test("malformedSeekIsADecodeFailureNamingTheParameter") {
    // One case per malformed shape. Each is a 400 with a sentence, not a 500 three layers down.
    List(
      "offset::banana",
      "offset::-1",
      "timestamp::",
      "timestamp::-1",
      "0::banana",
      "-1::100",
      "0::-5",
      "somewhere",
      "offset:41284" // one colon, not two
    ).foreach { raw =>
      assert(seek(raw).isInstanceOf[DecodeResult.Failure], s"'$raw' should not have decoded: ${seek(raw)}")
    }
  }

  test("seekToAndPartitionRejectNonCanonicalIntegersAndUnicodeDigits") {
    List(
      "offset::-0",
      "offset::+0",
      "offset::+10",
      "offset::00",
      "offset::01",
      "offset::\u0660",
      "offset::\u0661",
      "timestamp::-0",
      "timestamp::+0",
      "timestamp::+10",
      "timestamp::00",
      "timestamp::01",
      "timestamp::\u0660",
      "-0::0",
      "+0::0",
      "+1::0",
      "00::0",
      "01::0",
      "\u0660::0",
      "\u0661::100",
      "0::-0",
      "0::+0",
      "0::+10",
      "0::00",
      "0::01",
      "0::\u0660",
      "0::\u0661"
    ).foreach { raw =>
      val result = seek(raw)
      assert(result.isInstanceOf[DecodeResult.Error], s"expected Error for seekTo='$raw', got $result")
    }

    List(
      "-0",
      "+0",
      "+1",
      "00",
      "01",
      "\u0660",
      "\u0661",
      "0,-0",
      "0,01",
      "0,\u0661"
    ).foreach { raw =>
      val result = partitions(raw)
      assert(result.isInstanceOf[DecodeResult.Error], s"expected Error for partition='$raw', got $result")
    }

    // Canonical zero and positive base-10 numbers remain accepted.
    assertEquals(seek("offset::0"), DecodeResult.Value(SeekMode.AtOffset(offset(0L))))
    assertEquals(seek("timestamp::0"), DecodeResult.Value(SeekMode.AtTimestamp(0L)))
    assertEquals(seek("0::0"), DecodeResult.Value(SeekMode.AtOffsets(Map(partition(0) -> offset(0L)))))
    assertEquals(partitions("0"), DecodeResult.Value(Some(NonEmptySet.of(partition(0)))))
  }

  test("theSeekFormsMayNotBeMixed") {
    // Refused rather than resolved by a precedence rule. A precedence rule is something the caller has to
    // know; a refusal is something they are told.
    assert(seek("beginning", "0::100").isInstanceOf[DecodeResult.Failure])
    assert(seek("offset::10", "0::100").isInstanceOf[DecodeResult.Failure])
    assert(seek("beginning", "latest").isInstanceOf[DecodeResult.Failure])
  }

  test("aPerPartitionSeekThatNamesAPartitionTwiceIsRefused") {
    assert(seek("0::100", "0::250").isInstanceOf[DecodeResult.Failure])
  }

  test("anAbsentSeekIsMissingAndNotADefault") {
    // The endpoint decides what "no seek given" means, so that the decision is visible in the endpoint and in
    // the generated document rather than buried in a codec.
    assertEquals(seek(), DecodeResult.Missing)
    assertEquals(BrowseParams.optionalSeekModeCodec.decode(Nil), DecodeResult.Value(None))
    assertEquals(
      BrowseParams.optionalSeekModeCodec.decode(List("latest")),
      DecodeResult.Value(Some(SeekMode.Latest))
    )
  }

  test("partitionListRejectsNegativesAndDuplicates") {
    assert(partitions("-1").isInstanceOf[DecodeResult.Failure])
    assert(partitions("0", "0").isInstanceOf[DecodeResult.Failure])
    assert(partitions("0,1,0").isInstanceOf[DecodeResult.Failure])
    assert(partitions("banana").isInstanceOf[DecodeResult.Failure])

    partitions("2", "0", "2") match {
      case DecodeResult.Error(raw, error) =>
        assertEquals(raw, "2")
        assertEquals(error.getMessage, "partition 2 is named twice")
      case other => fail(s"expected Error for duplicate partition, got $other")
    }
  }

  test("largeUnsortedPartitionListDecodesInSortedOrder") {
    val count = 5000
    val reversed = (count - 1 to 0 by -1).map(_.toString).toList
    val decoded = BrowseParams.partitionsCodec.decode(reversed)
    decoded match {
      case DecodeResult.Value(Some(set)) =>
        assertEquals(set.toSortedSet.size, count)
        assertEquals(set.toSortedSet.head, partition(0))
        assertEquals(set.toSortedSet.last, partition(count - 1))
      case other => fail(s"expected Value(Some(NonEmptySet)), got $other")
    }
  }

  test("anAbsentPartitionListMeansEveryPartitionButAnEmptyOrBlankEntryIsAFailure") {
    // A client whose partition filter produced nothing has a bug. Reading the whole topic instead would be
    // the most expensive possible way to hide it, and blank segments inside a mixed list must not be
    // silently dropped.
    assertEquals(partitions(), DecodeResult.Value(None))
    List(
      List(""),
      List("   "),
      List(","),
      List("0,,3"),
      List("0,"),
      List(",0"),
      List("0", ""),
      List("0", "   ", "3")
    ).foreach { raw =>
      val result = BrowseParams.partitionsCodec.decode(raw)
      assert(result.isInstanceOf[DecodeResult.Error], s"expected Error for $raw, got $result")
    }
  }

  test("aPartitionListIsAcceptedRepeatedOrCommaSeparatedAndMeansTheSameThing") {
    val expected = DecodeResult.Value(Some(NonEmptySet.of(partition(0), partition(1), partition(3))))
    assertEquals(partitions("0", "1", "3"), expected)
    assertEquals(partitions("0,1,3"), expected)
    assertEquals(partitions("0", "1,3"), expected)
  }

  test("partitionListRoundTripsInSortedOrder") {
    val set = Some(NonEmptySet.of(partition(3), partition(0), partition(1)))
    val encoded = BrowseParams.partitionsCodec.encode(set)
    assertEquals(encoded, List("0", "1", "3"))
    assertEquals(BrowseParams.partitionsCodec.decode(encoded), DecodeResult.Value(set))
  }

  test("directionAndIsolationRoundTripAndAreCaseInsensitive") {
    Direction.All.foreach { direction =>
      assertEquals(BrowseParams.directionCodec.decode(direction.wire), DecodeResult.Value(direction))
      assertEquals(
        BrowseParams.directionCodec.decode(s" ${direction.wire.toLowerCase} "),
        DecodeResult.Value(direction)
      )
      assertEquals(BrowseParams.directionCodec.encode(direction), direction.wire)
    }
    IsolationLevel.All.foreach { level =>
      assertEquals(BrowseParams.isolationCodec.decode(level.wire), DecodeResult.Value(level))
      assertEquals(
        BrowseParams.isolationCodec.decode(s" ${level.wire.toLowerCase} "),
        DecodeResult.Value(level)
      )
      assertEquals(BrowseParams.isolationCodec.encode(level), level.wire)
    }
    BrowseParams.directionCodec.decode("sideways") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "direction")
      case other => fail(s"expected KernelDecodeFailure for direction, got $other")
    }
    BrowseParams.isolationCodec.decode("read_whatever") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "isolation")
      case other => fail(s"expected KernelDecodeFailure for isolation, got $other")
    }
  }

  test("browse vocabulary is decoded independently of the host locale") {
    BrowseParamsSuite.withDefaultLocale(Locale.forLanguageTag("tr-TR")) {
      assertEquals(
        BrowseParams.isolationCodec.decode("read_committed"),
        DecodeResult.Value(IsolationLevel.ReadCommitted)
      )
      assertEquals(
        seek("TIMESTAMP::1767225600000"),
        DecodeResult.Value(SeekMode.AtTimestamp(1767225600000L))
      )
    }
  }

  test("theDefaultDirectionOfASeekIsCarriedByTheKernelAndNotReinventedHere") {
    // Stated as a test because a second answer to "which way does 'latest' read?" in the contract would be a
    // second answer, and the two would differ the first time either changed.
    assertEquals(SeekMode.defaultDirection(SeekMode.Latest), Direction.Backward)
    assertEquals(SeekMode.defaultDirection(SeekMode.Beginning), Direction.Forward)
  }

  property("seekModeCodecRoundTripsAllRepresentableModesInCanonicalOrder") {
    forAll(nonEmptySeekModeGen) { mode =>
      val encoded = BrowseParams.seekModeCodec.encode(mode)
      assert(encoded.nonEmpty)
      assertEquals(BrowseParams.seekModeCodec.decode(encoded), DecodeResult.Value(mode))
      assertEquals(BrowseParams.optionalSeekModeCodec.decode(encoded), DecodeResult.Value(Some(mode)))
      mode match {
        case SeekMode.AtOffsets(perPartition) =>
          val expectedOrder = perPartition.keys.toList.map(_.value).sorted
          val encodedOrder = encoded.map(_.takeWhile(_ != ':').toInt)
          assertEquals(encodedOrder, expectedOrder)
        case _ => ()
      }
    }
  }

  property("optionalSeekModeCodecRoundTripsOptionSeekMode") {
    forAll(Gen.option(nonEmptySeekModeGen)) { maybeMode =>
      val encoded = BrowseParams.optionalSeekModeCodec.encode(maybeMode)
      assertEquals(BrowseParams.optionalSeekModeCodec.decode(encoded), DecodeResult.Value(maybeMode))
    }
  }

  property("partitionsCodecRoundTripsBothRepeatedAndCommaSeparatedInSortedOrder") {
    forAll(partitionSetGen) { maybeSet =>
      val encoded = BrowseParams.partitionsCodec.encode(maybeSet)
      assertEquals(BrowseParams.partitionsCodec.decode(encoded), DecodeResult.Value(maybeSet))
      maybeSet match {
        case None => assertEquals(encoded, Nil)
        case Some(set) =>
          val expected = set.toSortedSet.toList.map(_.value)
          assertEquals(encoded.map(_.toInt), expected)
          assertEquals(
            BrowseParams.partitionsCodec.decode(List(encoded.mkString(","))),
            DecodeResult.Value(maybeSet)
          )
      }
    }
  }
}

private object BrowseParamsSuite {

  def withDefaultLocale[A](locale: Locale)(body: => A): A =
    synchronized {
      val previous = Locale.getDefault
      try {
        Locale.setDefault(locale)
        body
      } finally Locale.setDefault(previous)
    }
}
