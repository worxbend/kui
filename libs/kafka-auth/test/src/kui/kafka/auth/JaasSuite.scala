package kui.kafka.auth

import java.util.Collections

import scala.jdk.CollectionConverters.*

import org.apache.kafka.common.config.types.Password
import org.apache.kafka.common.security.JaasContext
import org.scalacheck.Prop.forAll
import org.scalacheck.{Gen, Prop}

import kui.kafka.auth.Jaas.{JaasFlag, JaasValue}
import kui.kernel.Secret
import kui.testkit.{ClusterGenerators, KuiSuite, RedactionAssertions}

/** The test that closes the injection bug.
  *
  * `renderedJaasParsesBackToTheInput` is not checked against a reimplementation of the JAAS grammar, which
  * could share a bug with the renderer. It is checked against `JaasContext.loadClientContext`, which is the
  * code Kafka itself runs on the string KUI produces. If it parses back to exactly the options that went in,
  * and to no others, then no password can end a quoted value early and smuggle a login-module option past the
  * operator.
  */
final class JaasSuite extends KuiSuite {

  /** A thousand samples rather than the project default of a hundred.
    *
    * This is the one property in KUI whose failure is a security defect rather than a bug, and its input
    * space — the awkward characters of a password — is small enough that a thousand samples cover it densely
    * and cost a fraction of a second.
    */
  override def scalaCheckTestParameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(1000)

  /** Parses a rendered `sasl.jaas.config` the way a Kafka client does. */
  private def parseOptions(jaas: String): Map[String, String] = {
    val context =
      JaasContext.loadClientContext(Collections.singletonMap("sasl.jaas.config", new Password(jaas)))

    context.configurationEntries
      .get(0)
      .getOptions
      .asScala
      .map { (key, value) =>
        key -> String.valueOf(value)
      }
      .toMap
  }

  private val Backslash: String = "\\"
  private val Quote: String = "\""

  test("quoteEscapesBackslashThenQuote") {
    assertEquals(Jaas.quote(""), Quote + Quote)
    assertEquals(Jaas.quote("plain"), Quote + "plain" + Quote)
    assertEquals(Jaas.quote(Backslash), Quote + Backslash + Backslash + Quote)
    assertEquals(Jaas.quote(Quote), Quote + Backslash + Quote + Quote)
    assertEquals(
      Jaas.quote(Backslash + Quote),
      Quote + Backslash + Backslash + Backslash + Quote + Quote
    )
    assertEquals(
      Jaas.quote(Quote + Quote),
      Quote + Backslash + Quote + Backslash + Quote + Quote
    )
  }

  test("moduleTerminatesWithASemicolon") {
    val rendered = Jaas
      .module(LoginModules.Plain, "required", List("username" -> JaasValue.Plain("u")))
      .map(_.value)

    assertEquals(rendered, Right(s"${LoginModules.Plain} required username=${Quote}u${Quote};"))
  }

  test("aModuleWithNoOptionsIsStillWellFormed") {
    assertEquals(
      Jaas.module(LoginModules.OAuthBearer, "required", Nil).map(_.value),
      Right(s"${LoginModules.OAuthBearer} required;")
    )
  }

  test("rejectsControlCharacters") {
    val forbidden: List[Char] = List('\n', '\r', '\t', '\u0000', '\u007f')

    forbidden.foreach { bad =>
      val result = Jaas.module(
        LoginModules.Plain,
        "required",
        List("password" -> JaasValue.Hidden(Secret(s"prefix${bad}suffix")))
      )

      assert(result.isLeft, s"expected a rejection for character ${bad.toInt}")

      val message = result.left.map(_.message).left.getOrElse("")
      assert(message.contains("control character"), message)
      assert(!message.contains("prefix"), "the error echoed the value it refused")
    }
  }

  test("theRejectionNamesTheOptionAndNotTheValue") {
    val result = Jaas.module(
      LoginModules.Plain,
      "required",
      List("password" -> JaasValue.Hidden(Secret("line\nbreak")))
    )

    assertEquals(result.left.map(_.fieldName), Left("sasl.jaas.config.password"))
  }

  property("renderedJaasParsesBackToTheInput") {
    forAll(ClusterGenerators.genUsername, ClusterGenerators.genAwkwardSecretString) { (user, password) =>
      val rendered = Jaas
        .module(
          LoginModules.Scram,
          "required",
          List(
            "username" -> JaasValue.Plain(user),
            "password" -> JaasValue.Hidden(Secret(password))
          )
        )
        .map(_.value)

      rendered match {
        case Left(error) => Prop.falsified :| s"refused a legal password: ${error.fieldName}"
        case Right(jaas) =>
          val parsed = parseOptions(jaas)

          assertEquals(parsed.get("username"), Some(user))
          assertEquals(parsed.get("password"), Some(password))
          // Nothing was injected: exactly the two options that were rendered came back.
          assertEquals(parsed.keySet, Set("username", "password"))
          Prop.passed
      }
    }
  }

  property("aPasswordThatWouldCloseTheQuotedValueEarlyDoesNot") {
    val hostile: Gen[String] = Gen.oneOf(
      Quote + " password=" + Quote + "injected",
      Quote + "; org.example.Evil required x=" + Quote + "1" + Quote + ";",
      Backslash,
      Backslash + Backslash + Quote + " serviceName=" + Quote + "kafka"
    )

    forAll(hostile) { password =>
      val jaas = Jaas
        .module(
          LoginModules.Plain,
          "required",
          List(
            "username" -> JaasValue.Plain("u"),
            "password" -> JaasValue.Hidden(Secret(password))
          )
        )
        .map(_.value)
        .getOrElse("")

      val parsed = parseOptions(jaas)

      assertEquals(parsed.keySet, Set("username", "password"))
      assertEquals(parsed.get("password"), Some(password))
    }
  }

  test("jaasFlagRoundTripsAllClosedWireValuesAndRejectsInvalidOnes") {
    val _ = summon[CanEqual[JaasFlag, JaasFlag]]
    assertEquals(
      JaasFlag.values.toList.map(_.wire),
      List("required", "requisite", "sufficient", "optional")
    )
    JaasFlag.values.foreach { flag =>
      assertEquals(JaasFlag.fromWire(flag.wire), Some(flag))
    }

    val invalidFlags = List("", " ", "REQUIRED", "required;", "required x=1", "required\n", "unknown")
    invalidFlags.foreach { raw =>
      assertEquals(JaasFlag.fromWire(raw), None, s"expected $raw to be rejected")
    }
  }

  test("moduleAllAccumulatesMultipleInvalidOptionsWithoutEchoingSecrets") {
    val secretUser = "kUiS3cr3t-user\nline"
    val secretPass = "kUiS3cr3t-pass\tline"

    val result = Jaas.moduleAll(
      LoginModules.Scram,
      JaasFlag.Required,
      List(
        "username" -> JaasValue.Plain(secretUser),
        "password" -> JaasValue.Hidden(Secret(secretPass))
      )
    )

    result match {
      case Right(rendered) => fail(s"expected accumulated errors, got ${rendered.value}")
      case Left(errors) =>
        assertEquals(
          errors.toList.map(_.fieldName),
          List("sasl.jaas.config.username", "sasl.jaas.config.password")
        )
        val text = errors.toList.map(e => s"${e.fieldName}: ${e.message} (${e.toString})").mkString("\n")
        RedactionAssertions.assertNoLeak(text, "kUiS3cr3t-user")
        RedactionAssertions.assertNoLeak(text, "kUiS3cr3t-pass")
    }

    // Legacy Jaas.module returns the first accumulated error for source/binary compatibility.
    val compat = Jaas.module(
      LoginModules.Scram,
      "required",
      List(
        "username" -> JaasValue.Plain(secretUser),
        "password" -> JaasValue.Hidden(Secret(secretPass))
      )
    )
    assertEquals(compat.left.map(_.fieldName), Left("sasl.jaas.config.username"))
  }

  test("moduleAllValidatesLoginModuleFlagAndOptionNamesAndAccumulatesAllViolations") {
    val badLoginModules = List(
      "",
      "PlainLoginModule",
      "org.example.Evil required;",
      "org.example..DoubleDot",
      "1invalid.Class",
      "org.example.Bad\nClass",
      "org.example.Bad\"Quote"
    )
    badLoginModules.foreach { badModule =>
      val res = Jaas.moduleAll(badModule, "required", Nil)
      assertEquals(
        res.left.map(_.toList.map(_.fieldName)),
        Left(List("sasl.jaas.config.loginModule")),
        s"expected invalid loginModule '$badModule' to fail"
      )
      res.left.foreach { errs =>
        if badModule.length >= 4 then
          RedactionAssertions.assertNoLeak(errs.toList.map(_.message).mkString("\n"), badModule)
      }
    }

    val badOptionNames =
      List("", "bad name", "bad=name", "bad;name", "bad\"name", "1bad", ".bad", "bad\nname")
    badOptionNames.foreach { badName =>
      val res = Jaas.moduleAll(LoginModules.Plain, JaasFlag.Required, List(badName -> JaasValue.Plain("ok")))
      assertEquals(
        res.left.map(_.toList.map(_.fieldName)),
        Left(List("sasl.jaas.config.optionName")),
        s"expected invalid option name '$badName' to fail"
      )
    }

    val combined = Jaas.moduleAll(
      "not a module; evil",
      "required; injected",
      List(
        "bad name" -> JaasValue.Plain("ok"),
        "bad;name2" -> JaasValue.Hidden(Secret("kUiS3cr3t-badval\nline")),
        "password" -> JaasValue.Hidden(Secret("kUiS3cr3t-pw\rline"))
      )
    )
    combined match {
      case Right(rendered) => fail(s"expected combined grammar failures, got ${rendered.value}")
      case Left(errors) =>
        assertEquals(
          errors.toList.map(_.fieldName),
          List(
            "sasl.jaas.config.loginModule",
            "sasl.jaas.config.flag",
            "sasl.jaas.config.optionName",
            "sasl.jaas.config.optionName",
            "sasl.jaas.config.optionValue",
            "sasl.jaas.config.password"
          )
        )
        val text = errors.toList.map(e => s"${e.fieldName}: ${e.message} (${e.toString})").mkString("\n")
        RedactionAssertions.assertNoLeak(text, "kUiS3cr3t-badval")
        RedactionAssertions.assertNoLeak(text, "kUiS3cr3t-pw")
    }

    // Valid inner-class FQCN and all four JaasFlags succeed.
    JaasFlag.values.foreach { flag =>
      val ok = Jaas.moduleAll(
        "org.example.Outer$InnerLoginModule",
        flag,
        List("user_name" -> JaasValue.Plain("alice"), "opt.key-1" -> JaasValue.Plain("v"))
      )
      assertEquals(
        ok.map(_.value),
        Right(s"org.example.Outer$$InnerLoginModule ${flag.wire} user_name=\"alice\" opt.key-1=\"v\";")
      )
    }
  }
}
