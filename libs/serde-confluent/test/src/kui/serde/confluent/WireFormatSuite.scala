package kui.serde.confluent

import java.util.Arrays

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.testkit.KuiSuite

/** The five-byte header, in both directions and in every way it can be wrong.
  *
  * This is the one part of the module that decides whether a record is "ours" at all, and it runs against
  * every payload of every browse. Everything it can misread is here.
  */
final class WireFormatSuite extends KuiSuite {

  private val body: Array[Byte] = Array[Byte](10, 20, 30)

  test("a framed payload reads back as the id and the body it was written with") {
    val framed = WireFormat.frame(42, body)
    assertEquals(framed.length, WireFormat.HeaderSize + body.length)
    WireFormat.read(framed) match {
      case Right(Framed(id, read)) =>
        assertEquals(id, 42)
        assertEquals(read.toSeq, body.toSeq)
      case Left(why) => fail(s"expected a framed payload, got: $why")
    }
  }

  test("a payload shorter than the header is refused, and the message says how short") {
    val tooShort = WireFormat.read(Array[Byte](0, 0, 0))
    assert(tooShort.isLeft)
    assert(tooShort.left.exists(_.contains("3 bytes")), tooShort)
  }

  test("a payload that does not start with the magic byte names the byte it did start with") {
    val notOurs = WireFormat.read("{\"id\":1}".getBytes("UTF-8"))
    assert(notOurs.left.exists(_.contains("0x7b")), notOurs)
  }

  test("four bytes that read as a non-positive id are rejected rather than asked about") {
    // A registry issues ids from one upwards, so this can only be four bytes of something else.
    val negative = Array[Byte](0, -1, -1, -1, -1, 9)
    assert(WireFormat.read(negative).left.exists(_.contains("not a Schema Registry payload")))
  }

  test("schema id zero is refused, because a registry allocates from one upwards") {
    // The existing case above uses -1, which leaves `id <= 0` and `id < 0` indistinguishable: the
    // weakening was green across all 279 cases of this module and its two neighbours. Zero is the
    // value four bytes of ordinary data most often produce after a leading zero byte.
    val zeroId = Array[Byte](0, 0, 0, 0, 0, 9)
    assert(
      WireFormat.read(zeroId).left.exists(_.contains("never issues an id below 1")),
      clue = WireFormat.read(zeroId).toString
    )
  }

  test("detection needs a body, not merely a header") {
    assert(!WireFormat.looksLikeRegistryPayload(WireFormat.frame(1, Array.empty)))
    assert(WireFormat.looksLikeRegistryPayload(WireFormat.frame(1, body)))
    assert(!WireFormat.looksLikeRegistryPayload("plain text".getBytes("UTF-8")))
  }

  test("Framed uses structural equality, consistent hashCode, deterministic toString, and CanEqual") {
    val framedBytes = WireFormat.frame(42, body)
    val first = WireFormat.read(framedBytes)
    val second = WireFormat.read(framedBytes)
    assertEquals(first, second)

    val a = Framed(42, Array[Byte](10, 20, 30))
    val b = Framed(42, Array[Byte](10, 20, 30))
    val c = Framed(42, Array[Byte](10, 20, 30))
    val differentId = Framed(43, Array[Byte](10, 20, 30))
    val differentBody = Framed(42, Array[Byte](10, 20, 31))

    val _: CanEqual[Framed, Framed] = summon[CanEqual[Framed, Framed]]

    // Reflexive, symmetric, transitive
    assert(a == a)
    assert(a == b && b == a)
    assert(a == b && b == c && a == c)
    assertEquals(a.hashCode, b.hashCode)

    // Inequality across fields and non-Framed values
    assert(a != differentId)
    assert(a != differentBody)
    assert(!a.equals("not a Framed"))

    // Deterministic, human-readable toString without Java array identity hash
    assertEquals(a.toString, "Framed(42, 3 bytes)")
    assert(!a.toString.contains("[B@"), a.toString)
  }

  test("readHeader matches read on valid, boundary, and malformed payloads") {
    val validMax = WireFormat.frame(Int.MaxValue, body)
    assertEquals(WireFormat.readHeader(validMax), Right(Int.MaxValue))
    assertEquals(WireFormat.read(validMax).map(_.schemaId), Right(Int.MaxValue))

    val samples = List(
      Array.emptyByteArray,
      Array[Byte](0, 0, 0),
      "{\"id\":1}".getBytes("UTF-8"),
      Array[Byte](0, 0, 0, 0, 0, 9),
      Array[Byte](0, -1, -1, -1, -1, 9),
      WireFormat.frame(1, Array.emptyByteArray),
      WireFormat.frame(42, body)
    )
    samples.foreach { bytes =>
      assertEquals(WireFormat.readHeader(bytes), WireFormat.read(bytes).map(_.schemaId))
    }
  }

  private val genBytes: Gen[Array[Byte]] =
    Gen.chooseNum(0, 64).flatMap(n => Gen.listOfN(n, Gen.choose(Byte.MinValue, Byte.MaxValue)).map(_.toArray))

  private val genPositiveId: Gen[Int] =
    Gen.frequency(
      1 -> Gen.const(1),
      1 -> Gen.const(Int.MaxValue),
      8 -> Gen.posNum[Int]
    )

  private val genCandidatePayload: Gen[Array[Byte]] =
    Gen.oneOf(
      genBytes,
      for {
        id <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
        tail <- genBytes
      } yield WireFormat.frame(id, tail)
    )

  property("frameAndReadRoundTripForEveryPositiveSchemaIdAndArbitraryBody") {
    forAll(genPositiveId, genBytes) { (id, payload) =>
      val framed = WireFormat.frame(id, payload)
      assertEquals(framed.length, WireFormat.HeaderSize + payload.length)
      assertEquals(WireFormat.read(framed), Right(Framed(id, payload)))
      assertEquals(WireFormat.readHeader(framed), Right(id))
      assertEquals(WireFormat.looksLikeRegistryPayload(framed), payload.nonEmpty)
    }
  }

  property("readHeaderMatchesReadOnArbitraryBytesAndNeverThrows") {
    forAll(genCandidatePayload) { bytes =>
      assertEquals(WireFormat.readHeader(bytes), WireFormat.read(bytes).map(_.schemaId))
      val looksLike = WireFormat.looksLikeRegistryPayload(bytes)
      if bytes.length <= WireFormat.HeaderSize || bytes(0) != WireFormat.MagicByte then assert(!looksLike)
      else assert(looksLike)
    }
  }

  property("framedObeysEqualityHashCodeAndToStringLaws") {
    forAll(
      Gen.chooseNum(Int.MinValue, Int.MaxValue),
      genBytes,
      Gen.chooseNum(Int.MinValue, Int.MaxValue),
      genBytes
    ) { (id1, body1, id2, body2) =>
      val a = Framed(id1, body1.clone())
      val b = Framed(id1, body1.clone())
      val c = Framed(id1, body1.clone())
      val other = Framed(id2, body2.clone())

      assert(a == a)
      assert(a == b && b == a)
      assert(a == b && b == c && a == c)
      assertEquals(a.hashCode, b.hashCode)
      assertEquals(a == other, id1 == id2 && Arrays.equals(body1, body2))
      assertEquals(a.toString, s"Framed($id1, ${body1.length} bytes)")
      assert(!a.toString.contains("[B@"), a.toString)
    }
  }
}
