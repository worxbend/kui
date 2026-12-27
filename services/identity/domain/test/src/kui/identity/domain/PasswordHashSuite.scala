package kui.identity.domain

import java.util.{Base64, Locale}

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{Secret, UserName, ValidationError}
import kui.testkit.KuiSuite

/** That an encoded password hash survives the round trip, and that everything which is not one is refused
  * with a message rather than an exception.
  *
  * The refusals matter more than the round trip. A hash is read out of a configuration file an operator
  * typed, and the two ways of getting it wrong — a truncated paste and a hand-edited iteration count — both
  * produce a string that looks close enough to be plausible.
  */
final class PasswordHashSuite extends KuiSuite {

  private val encoded: String = "pbkdf2-sha256$210000$c2FsdHktc2FsdA$ZGVyaXZlZC1rZXk"

  /** Unpadded base64url of `size` random bytes: the exact form a salt or derived key is stored in. */
  private def segment(minBytes: Int, maxBytes: Int): Gen[String] =
    Gen
      .chooseNum(minBytes, maxBytes)
      .flatMap(size => Gen.listOfN(size, Gen.choose(Byte.MinValue, Byte.MaxValue)))
      .map(bytes => Base64.getUrlEncoder.withoutPadding.encodeToString(bytes.toArray))

  private val hashes: Gen[PasswordHash] =
    for {
      algorithm <- Gen.oneOf(PasswordAlgorithm.values.toList)
      iterations <- Gen.chooseNum(PasswordHash.MinIterations, Int.MaxValue)
      salt <- segment(1, 64)
      key <- segment(1, 64)
    } yield PasswordHash(algorithm, iterations, salt, key)

  property("any well-formed hash encodes and parses back to itself") {
    forAll(hashes) { hash =>
      assertEquals(PasswordHash.parse(Secret(hash.encoded)), Right(hash))
    }
  }

  property("toString never carries the salt or the derived key, alone or inside a UserRecord") {
    // Sixteen bytes and up, so a segment is at least 22 characters and cannot coincide with the fixed
    // text of the rendering (`pbkdf2-sha256`, `iterations=`) by chance.
    val wide = for {
      hash <- hashes
      salt <- segment(16, 64)
      key <- segment(16, 64)
    } yield hash.copy(saltBase64 = salt, hashBase64 = key)

    forAll(wide) { hash =>
      val rendered = hash.toString
      val user = UserRecord(UserName.unsafe("alice"), hash, Set("ops"), mustChangePassword = false).toString

      assertEquals(rendered, s"PasswordHash(${hash.algorithm.wire},iterations=${hash.iterations},***)")
      List(rendered, user).foreach { text =>
        assert(!text.contains(hash.saltBase64), text)
        assert(!text.contains(hash.hashBase64), text)
        assert(!text.contains(hash.encoded), text)
      }
    }
  }

  property("a refused hash never echoes the secret it was given") {
    // Anything that is not one of the separators' four-way split is refused with a shape, not a value.
    val junk = Gen.alphaNumStr.suchThat(_.length >= 8).map(text => s"x$text")

    forAll(junk) { raw =>
      PasswordHash.parse(Secret(raw)) match {
        case Left(problem) => assert(!problem.message.contains(raw), problem.message)
        case Right(parsed) => fail(s"accepted a value with no separators: $parsed")
      }
    }
  }

  test("an encoded hash parses into its four parts and encodes back to the same string") {
    val parsed = PasswordHash.parse(Secret(encoded)).fold(problem => fail(problem.message), identity)

    assertEquals(parsed.algorithm, PasswordAlgorithm.Pbkdf2HmacSha256)
    assertEquals(parsed.iterations, 210000)
    assertEquals(parsed.saltBase64, "c2FsdHktc2FsdA")
    assertEquals(parsed.hashBase64, "ZGVyaXZlZC1rZXk")
    assertEquals(parsed.encoded, encoded)
  }

  test("the algorithm travels in the hash, so a future one can be added without a migration") {
    // Not a bug report: this is the property the format exists for. A hash written by today's algorithm
    // keeps naming today's algorithm, whatever `PasswordAlgorithm.Current` becomes later.
    assertEquals(PasswordAlgorithm.Current, PasswordAlgorithm.Pbkdf2HmacSha256)
    assertEquals(PasswordAlgorithm.fromWire("pbkdf2-sha256"), Some(PasswordAlgorithm.Pbkdf2HmacSha256))
    assertEquals(PasswordAlgorithm.fromWire("bcrypt"), None)
  }

  test("identity wire vocabulary is decoded independently of the host locale") {
    LocaleGuard.withDefault(Locale.forLanguageTag("tr-TR")) {
      assertEquals(AuthMode.fromWire("OIDC"), Some(AuthMode.Oidc))
      assertEquals(PasswordAlgorithm.fromWire("PBKDF2-SHA256"), Some(PasswordAlgorithm.Pbkdf2HmacSha256))
    }
  }

  test("a truncated hash is refused, and the failure does not echo the value") {
    val truncated = "pbkdf2-sha256$210000$c2FsdHktc2FsdA"
    val problem = PasswordHash
      .parse(Secret(truncated))
      .fold(identity, _ => fail("expected a truncated hash to be refused"))

    assert(problem.message.contains("four"), problem.message)
    assert(!problem.message.contains("c2FsdHktc2FsdA"), problem.message)
  }

  test("an unknown algorithm names the ones that exist") {
    val problem = PasswordHash
      .parse(Secret("bcrypt$12$c2FsdA$aGFzaA"))
      .fold(identity, _ => fail("expected an unknown algorithm to be refused"))

    assert(problem.message.contains("pbkdf2-sha256"), problem.message)
  }

  test("an iteration count below the minimum floor or non-numeric is refused (SEC-09)") {
    List(
      "pbkdf2-sha256$0$c2FsdA$aGFzaA",
      "pbkdf2-sha256$1$c2FsdA$aGFzaA",
      "pbkdf2-sha256$10000$c2FsdA$aGFzaA",
      "pbkdf2-sha256$209999$c2FsdA$aGFzaA",
      "pbkdf2-sha256$many$c2FsdA$aGFzaA"
    ).foreach { bad =>
      assert(PasswordHash.parse(Secret(bad)).isLeft, bad)
    }
  }

  test("an empty salt or key is refused, because both would verify against nothing") {
    assert(PasswordHash.parse(Secret("pbkdf2-sha256$210000$$aGFzaA")).isLeft)
    assert(PasswordHash.parse(Secret("pbkdf2-sha256$210000$c2FsdA$")).isLeft)
  }

  test("toString redacts the salt and derived key on PasswordHash and UserRecord") {
    val parsed = PasswordHash.parse(Secret(encoded)).fold(problem => fail(problem.message), identity)
    val rendered = parsed.toString

    assertEquals(rendered, "PasswordHash(pbkdf2-sha256,iterations=210000,***)")
    assert(!rendered.contains("c2FsdHktc2FsdA"), rendered)
    assert(!rendered.contains("ZGVyaXZlZC1rZXk"), rendered)

    val user = UserRecord(kui.kernel.UserName.unsafe("alice"), parsed, Set("ops"), mustChangePassword = false)
    val userRendered = user.toString
    assert(!userRendered.contains("c2FsdHktc2FsdA"), userRendered)
    assert(!userRendered.contains("ZGVyaXZlZC1rZXk"), userRendered)
    assert(userRendered.contains("PasswordHash(pbkdf2-sha256,iterations=210000,***)"), userRendered)
  }

  test("parse failures never echo raw algorithm, iteration, salt, or key segments") {
    val secretAlg = "secret-raw-password-alg"
    val badAlg = PasswordHash
      .parse(Secret(s"$secretAlg$$210000$$c2FsdA$$aGFzaA"))
      .fold(identity, _ => fail("expected bad algorithm to be refused"))
    assert(!badAlg.message.contains(secretAlg), badAlg.message)

    val secretIter = "not-an-iter-secret"
    val badIter = PasswordHash
      .parse(Secret(s"pbkdf2-sha256$$$secretIter$$c2FsdA$$aGFzaA"))
      .fold(identity, _ => fail("expected bad iteration count to be refused"))
    assert(!badIter.message.contains(secretIter), badIter.message)

    val badSalt = "not!base64!salt"
    val badB64 = PasswordHash
      .parse(Secret(s"pbkdf2-sha256$$210000$$$badSalt$$aGFzaA"))
      .fold(identity, _ => fail("expected invalid base64url salt to be refused"))
    assert(!badB64.message.contains(badSalt), badB64.message)
  }

  test("trailing delimiters are refused rather than silently stripped") {
    List(
      s"$encoded$$",
      s"$encoded$$$$",
      "pbkdf2-sha256$210000$c2FsdA$aGFzaA$"
    ).foreach { trailing =>
      assert(PasswordHash.parse(Secret(trailing)).isLeft, s"accepted trailing delimiter: $trailing")
    }
  }

  test("salt and derived key must be unpadded valid base64url decoding to non-empty bytes") {
    List(
      // Standard base64 padding '=' is refused
      "pbkdf2-sha256$210000$c2FsdA==$aGFzaA",
      "pbkdf2-sha256$210000$c2FsdA$aGFzaA==",
      // Standard base64 '+' and '/' are illegal in base64url
      "pbkdf2-sha256$210000$c2Fs+A$aGFzaA",
      "pbkdf2-sha256$210000$c2FsdA$aGFz/A",
      // Illegal characters and invalid base64 lengths (length % 4 == 1)
      "pbkdf2-sha256$210000$not base64!$aGFzaA",
      "pbkdf2-sha256$210000$c2FsdA$not base64!",
      "pbkdf2-sha256$210000$a$aGFzaA",
      "pbkdf2-sha256$210000$c2FsdA$a"
    ).foreach { malformed =>
      assert(PasswordHash.parse(Secret(malformed)).isLeft, s"accepted invalid base64url: $malformed")
    }

    // Valid base64url characters '-' and '_' without padding are accepted
    val withUrlChars = "pbkdf2-sha256$210000$ab-_cd$ef-_gh"
    assert(PasswordHash.parse(Secret(withUrlChars)).isRight, withUrlChars)
  }
}

/** That the password rules are the ones NIST still recommends, and that they are enforced as values. */
final class PasswordRulesSuite extends KuiSuite {

  private def refusal(length: Int): ValidationError =
    ValidationError.Range(
      "newPassword",
      Some(s"${PasswordRules.MinimumLength} characters"),
      Some(s"${PasswordRules.MaximumLength} characters"),
      s"$length characters"
    )

  property("every length inside the bounds is accepted, and the password comes back unchanged") {
    forAll(Gen.chooseNum(PasswordRules.MinimumLength, PasswordRules.MaximumLength), Gen.alphaNumChar) {
      (length, char) =>
        val password = char.toString * length
        assertEquals(PasswordRules.check(Secret(password)).map(_.value), Right(password))
    }
  }

  property("every length below the minimum is refused with both bounds and the length found") {
    forAll(Gen.chooseNum(0, PasswordRules.MinimumLength - 1)) { length =>
      assertEquals(PasswordRules.check(Secret("p" * length)).map(_.value), Left(refusal(length)))
    }
  }

  property("every length above the maximum is refused with both bounds and the length found") {
    forAll(Gen.chooseNum(PasswordRules.MaximumLength + 1, PasswordRules.MaximumLength * 4)) { length =>
      assertEquals(PasswordRules.check(Secret("p" * length)).map(_.value), Left(refusal(length)))
    }
  }

  test("a password shorter than the minimum is refused, and says both bounds") {
    val problem = PasswordRules
      .check(Secret("short"))
      .fold(identity, _ => fail("expected a short password to be refused"))

    assert(problem.message.contains(s"${PasswordRules.MinimumLength} characters"), problem.message)
  }

  test("a password at the minimum length is accepted") {
    val exactly = "a" * PasswordRules.MinimumLength
    assertEquals(PasswordRules.check(Secret(exactly)).map(_.value), Right(exactly))
  }

  test("an enormous password is refused, because hashing it is the denial of service") {
    assert(PasswordRules.check(Secret("a" * (PasswordRules.MaximumLength + 1))).isLeft)
  }

  test("the upper bound is an absolute number of characters, not whatever the constant happens to say") {
    // W11-A1: the case above is written against `MaximumLength` itself, so raising the constant to 64 MiB
    // keeps it green — the assertion compares the product against itself and can never fail. The bound is
    // a denial-of-service bound: PBKDF2 spends real time per byte, the endpoint is reachable without a
    // session, and "whatever is configured" is not a defence. Eight kilobytes is already far past any
    // passphrase a person types, so a deployment that needs more has a different problem.
    assert(
      PasswordRules.check(Secret("a" * 8192)).isLeft,
      s"an 8 KiB password was accepted; MaximumLength is ${PasswordRules.MaximumLength}"
    )
    assert(
      PasswordRules.MaximumLength <= 8192,
      s"MaximumLength is ${PasswordRules.MaximumLength}, which is a key derivation function's problem"
    )
  }

  test("there is no composition rule, deliberately") {
    // A long passphrase with no digit and no symbol is exactly what SP 800-63B asks for, and a rule that
    // refused it would be pushing people back towards `Password1!`.
    assert(PasswordRules.check(Secret("correct horse battery staple")).isRight)
  }
}
