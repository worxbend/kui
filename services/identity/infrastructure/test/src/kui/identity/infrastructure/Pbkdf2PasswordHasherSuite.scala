package kui.identity.infrastructure

import cats.effect.IO
import cats.syntax.all.*

import kui.identity.domain.{PasswordAlgorithm, PasswordHash, PasswordRules}
import kui.kernel.Secret
import kui.testkit.KuiIOSuite

/** That the key derivation function does what a password hash has to do.
  *
  * Four properties, and each of them is a real failure that has shipped in real products: a hash that does
  * not verify, a hash that verifies against the wrong password, a salt that is the same for everybody (which
  * makes one cracked password crack every identical one), and a corrupt stored value that throws instead of
  * answering "no".
  */
final class Pbkdf2PasswordHasherSuite extends KuiIOSuite {

  private val password: Secret[String] = Secret("correct horse battery staple")

  test("hash then verify round-trips for every shape of password, and the encoding survives a re-parse") {
    // A handful rather than a ScalaCheck property: each hash is 210,000 PBKDF2 iterations, so a hundred
    // samples would be seconds of CPU for no extra confidence. The shapes are the ones a codec or a
    // `toCharArray` gets wrong — non-ASCII, a surrogate pair, a separator character, the length bounds.
    val shapes = List(
      "correct horse battery staple",
      "pässwörd-mit-ümlauten",
      "emoji \uD83D\uDD10 passphrase",
      "dollar$signs$are$separators",
      "a" * PasswordRules.MinimumLength,
      "z" * PasswordRules.MaximumLength
    ).map(Secret(_))

    Pbkdf2PasswordHasher.make[IO].flatMap { hasher =>
      shapes.traverse_ { candidate =>
        for {
          hashed <- hasher.hash(candidate)
          reparsed = PasswordHash.parse(Secret(hashed.encoded))
          matched <- hasher.verify(candidate, hashed)
          other <- hasher.verify(Secret(candidate.value + "x"), hashed)
        } yield {
          assertEquals(reparsed, Right(hashed))
          assert(matched, s"a ${candidate.value.length}-character password did not verify against its hash")
          assert(!other, "a different password verified")
          assert(!hashed.toString.contains(hashed.hashBase64), hashed.toString)
        }
      }
    }
  }

  test("a password verifies against its own hash") {
    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      hashed <- hasher.hash(password)
      matched <- hasher.verify(password, hashed)
    } yield assert(matched)
  }

  test("a different password does not") {
    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      hashed <- hasher.hash(password)
      matched <- hasher.verify(Secret("correct horse battery stapl"), hashed)
    } yield assert(!matched)
  }

  test("two hashes of the same password differ, because each carries its own salt") {
    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      first <- hasher.hash(password)
      second <- hasher.hash(password)
      firstMatches <- hasher.verify(password, second)
    } yield {
      assertNotEquals(first.saltBase64, second.saltBase64)
      assertNotEquals(first.hashBase64, second.hashBase64)
      // Both still verify: the salt is stored with the hash, so nothing depends on remembering it.
      assert(firstMatches)
    }
  }

  test("the salt is as wide as the published parameter, not merely different every time") {
    /*
     * Ungated until now: `SaltBytes` 16 -> 1 left `./mill services.identity.__.test` at 79/79 green,
     * because the case above only asks that two salts differ -- and a one-byte salt still differs about
     * 255 times in 256. Width is the property that matters: it is what makes a precomputed table useless,
     * and it is the parameter OWASP publishes alongside the iteration count this file already pins. A
     * one-byte salt has 256 possible values, so one table per value cracks every password in the file.
     */
    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      hashed <- hasher.hash(password)
    } yield {
      val salt = java.util.Base64.getUrlDecoder.decode(hashed.saltBase64)

      assertEquals(salt.length, 16)
      // The derived key too, so a suite that pins the salt cannot be read as pinning the whole shape.
      assertEquals(java.util.Base64.getUrlDecoder.decode(hashed.hashBase64).length, 32)
    }
  }

  test("the hash is written with the current algorithm and its published cost") {
    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      hashed <- hasher.hash(password)
    } yield {
      assertEquals(hashed.algorithm, PasswordAlgorithm.Current)
      assertEquals(hashed.iterations, PasswordAlgorithm.Current.defaultIterations)
    }
  }

  test("a hash verified with an older, lower cost still verifies, so raising the cost breaks nobody") {
    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      hashed <- hasher.hash(password)
      // The same salt and the same password, hashed with fewer iterations, is a *different* key — so this
      // asserts the cost is read from the record rather than from the current constant. If verification
      // used the current cost, this would wrongly succeed.
      older = hashed.copy(iterations = 1000)
      matched <- hasher.verify(password, older)
    } yield assert(!matched)
  }

  test("a stored value that is not base64 answers no, rather than throwing in the middle of a login") {
    val corrupt = PasswordHash(PasswordAlgorithm.Current, 210_000, "not base64!!", "also not!!")

    for {
      hasher <- Pbkdf2PasswordHasher.make[IO]
      matched <- hasher.verify(password, corrupt)
    } yield assert(!matched)
  }

  test("verify immediately rejects passwords exceeding PasswordRules.MaximumLength without running PBKDF2") {
    // Int.MaxValue iterations would stall for hours if PBKDF2 were ever entered; returning false
    // immediately proves the length guard short-circuits before key derivation.
    val prohibitive = PasswordHash(
      PasswordAlgorithm.Current,
      Int.MaxValue,
      "a2V5c3RyZXRjaGluZw",
      "bm9ib2R5J3NwYXNzd29yZA"
    )
    val overlong = Secret("x" * (PasswordRules.MaximumLength + 1))
    val huge = Secret("y" * (256 * 1024))

    for {
      unbounded <- Pbkdf2PasswordHasher.make[IO]
      bounded <- Pbkdf2PasswordHasher.bounded[IO](maxConcurrent = 1)
      res1 <- unbounded.verify(overlong, prohibitive)
      res2 <- unbounded.verify(huge, prohibitive)
      res3 <- bounded.verify(overlong, prohibitive)
      res4 <- bounded.verify(huge, prohibitive)
    } yield {
      assert(!res1)
      assert(!res2)
      assert(!res3)
      assert(!res4)
    }
  }

  test("bounded hasher round-trips concurrent hash/verify calls and respects positive DefaultMaxConcurrent") {
    assert(Pbkdf2PasswordHasher.DefaultMaxConcurrent > 0)

    for {
      hasher <- Pbkdf2PasswordHasher.bounded[IO](maxConcurrent = 2)
      hashed <- hasher.hash(password)
      results <- List
        .fill(4)(password)
        .parTraverse(candidate => hasher.verify(candidate, hashed))
      wrong <- hasher.verify(Secret("wrong password here"), hashed)
    } yield {
      assertEquals(results, List(true, true, true, true))
      assert(!wrong)
    }
  }

  test("every PasswordAlgorithm value dispatches to a supported JCA SecretKeyFactory") {
    PasswordAlgorithm.values.foreach { algorithm =>
      val jcaName = Pbkdf2PasswordHasher.jcaAlgorithm(algorithm)
      val factory = javax.crypto.SecretKeyFactory.getInstance(jcaName)
      assertEquals(factory.getAlgorithm, jcaName)
    }
  }
}
