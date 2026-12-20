package kui.identity.app

import cats.effect.{ExitCode, IO, Ref}

import kui.identity.domain.{PasswordAlgorithm, PasswordHash, PasswordRules}
import kui.identity.infrastructure.Pbkdf2PasswordHasher
import kui.kernel.Secret
import kui.testkit.KuiIOSuite

/** The CLI contract for `HashPassword`: arguments are refused before touching stdin, invalid passwords fail
  * with `ExitCode(1)` without echoing plaintext, and valid trimmed passwords emit a single verifiable PBKDF2
  * hash line with `ExitCode.Success`.
  */
final class HashPasswordSuite extends KuiIOSuite {

  private def runCaptured(
      args: List[String],
      input: Option[String]
  ): IO[(ExitCode, List[String], Int)] =
    for {
      reads <- Ref.of[IO, Int](0)
      lines <- Ref.of[IO, List[String]](Nil)
      code <- HashPassword.runWith(
        args = args,
        readLine = reads.update(_ + 1).as(input),
        writeLine = line => lines.update(_ :+ line)
      )
      output <- lines.get
      readCount <- reads.get
    } yield (code, output, readCount)

  test("a password passed as an argument is refused, and nothing is hashed") {
    // Exit 2 rather than 1: 1 is "the password you typed is not acceptable", and a script that
    // distinguishes them is distinguishing "you used this wrongly" from "try a better password".
    // The refusal also has to happen *before* standard input is read, which is what makes this case
    // safe to run in a suite that has no standard input to give it.
    HashPassword.run(List("hunter2")).assertEquals(ExitCode(2))
  }

  test("several arguments are refused the same way") {
    HashPassword.run(List("--stdin", "hunter2")).assertEquals(ExitCode(2))
  }

  test("non-empty arguments print usage without reading stdin or echoing the secret argument") {
    runCaptured(List("super-secret-arg-value"), Some("ignored-stdin")).map { (code, output, readCount) =>
      assertEquals(code, ExitCode(2))
      assertEquals(readCount, 0, "stdin must never be read when arguments are supplied")
      assertEquals(output.size, 1)
      assert(output.head.contains("usage: HashPassword"), output.head)
      assert(output.head.contains("standard input"), output.head)
      assert(!output.head.contains("super-secret-arg-value"), output.head)
    }
  }

  test("EOF on stdin is rejected with ExitCode(1) and a length validation message") {
    runCaptured(Nil, None).map { (code, output, readCount) =>
      assertEquals(code, ExitCode(1))
      assertEquals(readCount, 1)
      assertEquals(output.size, 1)
      assert(output.head.contains(s"${PasswordRules.MinimumLength} characters"), output.head)
    }
  }

  test("blank or whitespace-only stdin is trimmed to empty and rejected with ExitCode(1)") {
    runCaptured(Nil, Some("   \t   ")).map { (code, output, readCount) =>
      assertEquals(code, ExitCode(1))
      assertEquals(readCount, 1)
      assertEquals(output.size, 1)
      assert(output.head.contains("0 characters"), output.head)
    }
  }

  test("too-short stdin password is rejected with ExitCode(1) without echoing plaintext") {
    val shortSecret = "tooshort!"
    runCaptured(Nil, Some(s"  $shortSecret  ")).map { (code, output, readCount) =>
      assertEquals(code, ExitCode(1))
      assertEquals(readCount, 1)
      assertEquals(output.size, 1)
      assert(output.head.contains(s"${PasswordRules.MinimumLength} characters"), output.head)
      assert(!output.head.contains(shortSecret), output.head)
    }
  }

  test("too-long stdin password is rejected with ExitCode(1) without echoing plaintext") {
    val overlongSecret = "a" * (PasswordRules.MaximumLength + 1)
    runCaptured(Nil, Some(overlongSecret)).map { (code, output, readCount) =>
      assertEquals(code, ExitCode(1))
      assertEquals(readCount, 1)
      assertEquals(output.size, 1)
      assert(output.head.contains(s"${PasswordRules.MaximumLength} characters"), output.head)
      assert(!output.head.contains(overlongSecret), output.head)
    }
  }

  test(
    "valid trimmed password prints one PasswordHash-valid, PBKDF2-verifiable line without echoing plaintext"
  ) {
    val plaintext = "correct horse battery staple"
    runCaptured(Nil, Some(s"  $plaintext  ")).flatMap { (code, output, readCount) =>
      val parsed = output match {
        case List(singleLine) =>
          assert(!singleLine.contains(plaintext), s"output echoed plaintext: $singleLine")
          PasswordHash.parse(Secret(singleLine)).fold(err => fail(err.message), identity)
        case other =>
          fail(s"expected exactly one encoded hash line, got $other")
      }
      for {
        hasher <- Pbkdf2PasswordHasher.make[IO]
        matchesTrimmed <- hasher.verify(Secret(plaintext), parsed)
        matchesUntrimmed <- hasher.verify(Secret(s"  $plaintext  "), parsed)
        matchesWrong <- hasher.verify(Secret("a completely different passphrase"), parsed)
      } yield {
        assertEquals(code, ExitCode.Success)
        assertEquals(readCount, 1)
        assertEquals(parsed.algorithm, PasswordAlgorithm.Current)
        assertEquals(parsed.iterations, PasswordAlgorithm.Current.defaultIterations)
        assertEquals(matchesTrimmed, true)
        assertEquals(matchesUntrimmed, false)
        assertEquals(matchesWrong, false)
      }
    }
  }
}
