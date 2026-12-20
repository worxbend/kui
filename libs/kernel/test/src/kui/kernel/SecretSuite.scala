package kui.kernel

import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll

/** The redaction guarantees of `Secret`, checked on every rendering path a secret can escape through.
  */
final class SecretSuite extends ScalaCheckSuite {

  property("toString never contains the value it wraps") {
    forAll { (raw: String) =>
      val rendered = Secret(raw).toString
      assertEquals(rendered, Secret.Redacted)
      assert(
        Secret.Redacted.contains(raw) || !rendered.contains(raw),
        s"the rendering '$rendered' leaked the secret"
      )
    }
  }

  test("string interpolation redacts, in every interpolator") {
    val secret = Secret("hunter2")
    assertEquals(s"$secret", "Secret(***)")
    assertEquals(s"password=$secret", "password=Secret(***)")
    assertEquals(f"$secret%s", "Secret(***)")
  }

  test("a case class that holds a secret redacts it too, because it delegates to toString") {
    final case class Config(user: String, password: Secret[String])
    assertEquals(Config("kui", Secret("hunter2")).toString, "Config(kui,Secret(***))")
  }

  test("a collection of secrets redacts every element") {
    assertEquals(List(Secret("a"), Secret("b")).toString, "List(Secret(***), Secret(***))")
    assertEquals(Some(Secret("a")).toString, "Some(Secret(***))")
  }

  property("two secrets are equal exactly when their values are") {
    forAll { (left: String, right: String) =>
      assertEquals(Secret(left) == Secret(right), left == right)
    }
  }

  property("two byte-array secrets compare structurally by content across distinct arrays") {
    forAll { (left: Array[Byte], right: Array[Byte]) =>
      assertEquals(Secret(left) == Secret(left.clone()), true)
      assertEquals(Secret(left) == Secret(right), left.sameElements(right))
    }
  }

  property("byte-array secrets redact toString and share the constant hash code") {
    forAll { (raw: Array[Byte]) =>
      val secret = Secret(raw)
      assertEquals(secret.toString, Secret.Redacted)
      assertEquals(secret.hashCode, Secret(Array.emptyByteArray).hashCode)
    }
  }

  test("case classes containing Secret[Array[Byte]] compare equal for identical key material") {
    final case class KeyHolder(id: String, key: Secret[Array[Byte]])
    val raw = "0123456789abcdef0123456789abcdef".getBytes("UTF-8")
    val first = KeyHolder("k1", Secret(raw))
    val second = KeyHolder("k1", Secret(raw.clone()))
    val different = KeyHolder("k1", Secret(raw.reverse))

    assertEquals(first, second)
    assertNotEquals(first, different)
    assertEquals(first.toString, "KeyHolder(k1,Secret(***))")
  }

  test("constant-time comparison handles empty, prefix, boundary, and negative byte values") {
    assertEquals(Secret("") == Secret(""), true)
    assertEquals(Secret("") == Secret("a"), false)
    assertEquals(Secret("a") == Secret(""), false)
    assertEquals(Secret("abc") == Secret("ab"), false)
    assertEquals(Secret("ab") == Secret("abc"), false)
    assertEquals(Secret("abc") == Secret("abcd"), false)
    assertEquals(Secret("abc") == Secret("xbc"), false)
    assertEquals(Secret("abc") == Secret("axc"), false)
    assertEquals(Secret("abc") == Secret("abx"), false)

    val signed = Array[Byte](-128, -1, 0, 1, 127)
    assertEquals(Secret(Array.emptyByteArray) == Secret(Array.emptyByteArray), true)
    assertEquals(Secret(Array.emptyByteArray) == Secret(Array[Byte](0)), false)
    assertEquals(Secret(Array[Byte](0)) == Secret(Array.emptyByteArray), false)
    assertEquals(Secret(signed) == Secret(signed.clone()), true)
    assertEquals(Secret(signed) == Secret(Array[Byte](-127, -1, 0, 1, 127)), false)
    assertEquals(Secret(signed) == Secret(Array[Byte](-128, -1, 0, 1, 126)), false)
    assertEquals(Secret(signed) == Secret(signed.init), false)
    assertEquals(Secret(signed.init) == Secret(signed), false)
    assertEquals(Secret(signed) == Secret(signed :+ 0.toByte), false)
  }

  test("a secret is never equal to its bare value") {
    assertNotEquals[Any, Any](Secret("hunter2"), "hunter2")
  }

  property("non-string, non-byte-array secrets compare by underlying value equality") {
    forAll { (left: Int, right: Int) =>
      assertEquals(Secret(left) == Secret(right), left == right)
      assertEquals(Secret(left).toString, Secret.Redacted)
      assertEquals(Secret(left).hashCode, Secret(0).hashCode)
    }
  }

  test("generic Secret[Int] equality distinguishes values and unrelated wrapped types") {
    assertEquals(Secret(42) == Secret(42), true)
    assertEquals(Secret(42) == Secret(43), false)
    assertEquals(Secret((1, true)) == Secret((1, true)), true)
    assertEquals(Secret((1, true)) == Secret((1, false)), false)
    assertNotEquals[Any, Any](Secret(42), Secret("42"))
    assertNotEquals[Any, Any](Secret(42), 42)
  }

  property("the hash code is the same for every secret, so it fingerprints nothing") {
    forAll { (raw: String) =>
      assertEquals(Secret(raw).hashCode, Secret("").hashCode)
    }
  }

  test("map derives a new secret without exposing the value on the way") {
    val derived = Secret("hunter2").map(_.getBytes("UTF-8").length)
    assertEquals(derived.value, 7)
    assertEquals(derived.toString, "Secret(***)")
  }

  test("value is the only way in") {
    assertEquals(Secret("hunter2").value, "hunter2")
  }

  test("Secret is not a case class, so nothing generates a leaking toString or a copy") {
    assert(
      compileErrors("""val p: Product = Secret("hunter2")""").nonEmpty,
      "Secret must not be a Product: a case class would generate a toString that prints the value"
    )
    assert(
      compileErrors("""Secret("hunter2").copy(underlying = "leaked")""").nonEmpty,
      "Secret must have no copy method"
    )
    assert(
      compileErrors("""val Secret(raw) = Secret("hunter2")""").nonEmpty,
      "Secret must not be destructurable by pattern matching"
    )
  }

  test("the constructor is private, so a secret can only be made through apply") {
    assert(
      compileErrors("""new Secret("hunter2")""").nonEmpty,
      "the constructor must be private"
    )
  }
}
