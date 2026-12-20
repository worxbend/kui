package kui.serde

import java.nio.charset.StandardCharsets

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.testkit.KuiSuite

final class DeserializeResultSuite extends KuiSuite {

  private def utf8(value: String): Array[Byte] =
    value.getBytes(StandardCharsets.UTF_8)

  test("RawHeader obeys structural equality, hashCode, and CanEqual laws") {
    val _ = summon[CanEqual[RawHeader, RawHeader]]
    val a = RawHeader("trace-id", Some(utf8("abc")))
    val b = RawHeader("trace-id", Some(utf8("abc")))
    val c = RawHeader("trace-id", Some(utf8("abc")))
    val differentValue = RawHeader("trace-id", Some(utf8("abd")))
    val differentKey = RawHeader("other-id", Some(utf8("abc")))
    val absent = RawHeader("trace-id", None)
    val absent2 = RawHeader("trace-id", None)
    val empty = RawHeader("trace-id", Some(Array.emptyByteArray))
    val empty2 = RawHeader("trace-id", Some(Array.emptyByteArray))

    assertEquals(a, a)
    assertEquals(a, b)
    assertEquals(b, a)
    assertEquals(b, c)
    assertEquals(a, c)
    assertEquals(a.hashCode(), b.hashCode())
    assert(a.sameAs(b))
    assert(b.sameAs(a))

    assertNotEquals(a, differentValue)
    assert(!a.sameAs(differentValue))
    assertNotEquals(a, differentKey)
    assert(!a.sameAs(differentKey))
    assertNotEquals(absent, empty)
    assert(!absent.sameAs(empty))
    assertEquals(absent, absent2)
    assertEquals(absent.hashCode(), absent2.hashCode())
    assertEquals(empty, empty2)
    assertEquals(empty.hashCode(), empty2.hashCode())
    assertEquals(a.equals("not a header"), false)
  }

  test("RawHeader works as a Set element and Map key with distinct backing byte arrays") {
    val key1 = RawHeader("k", Some(Array[Byte](1, 2, 3)))
    val key2 = RawHeader("k", Some(Array[Byte](1, 2, 3)))
    val absent1 = RawHeader("k", None)
    val absent2 = RawHeader("k", None)

    val set = Set(key1, absent1)
    assert(set.contains(key2))
    assert(set.contains(absent2))
    assertEquals((set + key2 + absent2).size, 2)

    val map = Map(key1 -> "present", absent1 -> "absent")
    assertEquals(map.get(key2), Some("present"))
    assertEquals(map.get(absent2), Some("absent"))
  }

  test("RawHeader.toString formats byte length instead of JVM array identity") {
    val withBytes = RawHeader("trace", Some(Array[Byte](1, 2, 3)))
    val emptyBytes = RawHeader("trace", Some(Array.emptyByteArray))
    val absent = RawHeader("trace", None)

    assertEquals(withBytes.toString, "RawHeader(trace, Some(3 bytes))")
    assertEquals(emptyBytes.toString, "RawHeader(trace, Some(0 bytes))")
    assertEquals(absent.toString, "RawHeader(trace, None)")
    assert(!withBytes.toString.contains("[B@"), withBytes.toString)
  }

  property("RawHeader equality and hashCode match structural byte equality") {
    val genBytes: Gen[Option[Array[Byte]]] =
      Gen.option(Gen.listOf(Gen.chooseNum(Byte.MinValue, Byte.MaxValue)).map(_.toArray))

    forAll(Gen.alphaNumStr, genBytes) { (key, maybeBytes) =>
      val left = RawHeader(key, maybeBytes.map(_.clone()))
      val right = RawHeader(key, maybeBytes.map(_.clone()))
      assertEquals(left, right)
      assertEquals(left.hashCode(), right.hashCode())
      assert(left.sameAs(right))
    }
  }

  test("SerializeFailure.toKuiError classifies every SerializeFailureReason when explicit error is absent") {
    val validation = SerializeFailure.validation(SerdeName.SchemaRegistry, "missing field 'id'")
    assertEquals(validation.toKuiError, ApplicationError.Invalid("missing field 'id'", Nil))
    assertEquals(validation.toKuiError.code, ErrorCode.Validation)
    assert(validation.toKuiError.isInstanceOf[ApplicationError])

    val encode = SerializeFailure.encode(SerdeName.SchemaRegistry, "cannot parse registered schema")
    assertEquals(encode.toKuiError, ApplicationError.InvalidState("cannot parse registered schema"))
    assertEquals(encode.toKuiError.code, ErrorCode.InvalidState)
    assert(encode.toKuiError.isInstanceOf[ApplicationError])

    val registryWithoutExplicit = SerializeFailure(
      SerdeName.SchemaRegistry,
      "schema registry unavailable",
      SerializeFailureReason.Registry,
      None
    )
    assertEquals(
      registryWithoutExplicit.toKuiError,
      InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "schema registry unavailable", Nil)
    )
    assertEquals(registryWithoutExplicit.toKuiError.code, ErrorCode.UpstreamUnavailable)
    assert(registryWithoutExplicit.toKuiError.isInstanceOf[InfrastructureError])

    val explicitOutage = InfrastructureError.Timeout("schema-registry", 5000L)
    val registryWithExplicit = SerializeFailure.registry(SerdeName.SchemaRegistry, explicitOutage)
    assertEquals(registryWithExplicit.toKuiError, explicitOutage)
  }
}
