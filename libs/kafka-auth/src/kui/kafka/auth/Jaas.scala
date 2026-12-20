package kui.kafka.auth

import scala.util.matching.Regex

import cats.data.NonEmptyList

import kui.kernel.{Secret, ValidationError}

/** The JAAS grammar, and only it.
  *
  * `sasl.jaas.config` is parsed by Kafka with the `javax.security.auth.login` grammar, which is read by a
  * `java.io.StreamTokenizer` configured with the double quote as its quote character. That tokenizer
  * understands an escaped backslash and an escaped double quote inside a quoted value, and it does not
  * understand a raw line break inside one — there is no escape sequence that carries one through.
  *
  * Both facts are encoded here rather than discovered by an operator whose password happens to contain a
  * quote. The alternative, which two of the products KUI is measured against actually ship, is
  * `String.format` with the password interpolated raw: a password containing `" ` ends the quoted value early
  * and everything after it becomes further login-module options that the operator did not write.
  */
object Jaas {

  /** The four control flags defined by the `javax.security.auth.login` JAAS grammar. */
  enum JaasFlag(val wire: String) {
    case Required extends JaasFlag("required")
    case Requisite extends JaasFlag("requisite")
    case Sufficient extends JaasFlag("sufficient")
    case Optional extends JaasFlag("optional")
  }

  object JaasFlag {
    given CanEqual[JaasFlag, JaasFlag] = CanEqual.derived

    def fromWire(raw: String): Option[JaasFlag] =
      values.find(_.wire == raw)
  }

  /** One option value, and whether it may be printed. */
  enum JaasValue {
    case Plain(v: String)
    case Hidden(v: Secret[String])

    private[auth] def raw: String = this match {
      case Plain(v) => v
      case Hidden(v) => v.value
    }
  }

  object JaasValue {
    given CanEqual[JaasValue, JaasValue] = CanEqual.derived
  }

  private val LoginModulePattern: Regex =
    "^[A-Za-z_$][A-Za-z0-9_$]*(?:\\.[A-Za-z_$][A-Za-z0-9_$]*)+$".r

  private val OptionNamePattern: Regex =
    "^[A-Za-z_][A-Za-z0-9._-]*$".r

  /** The characters the grammar cannot carry, exposed so that an error message can name the class rather than
    * echoing the value: the C0 control characters (line feed, carriage return and tab among them) and DEL.
    */
  val forbiddenCharacters: Set[Char] =
    ((0 to 0x1f).map(_.toChar) :+ 0x7f.toChar).toSet

  /** Backslash becomes two backslashes, a double quote becomes an escaped double quote, and the result is
    * wrapped in double quotes.
    *
    * The order matters and is the whole trick: escaping the quote first and the backslash second would turn
    * `\"` into `\\\"`, which the tokenizer reads as a literal backslash followed by the end of the value.
    */
  def quote(value: String): String = {
    val escaped = value.replace("\\", "\\\\").replace("\"", "\\\"")
    s"\"$escaped\""
  }

  /** Renders `<loginModule> <flag> k="v" k2="v2";` — one module terminated by a semicolon, which is the shape
    * `sasl.jaas.config` takes for a client — and accumulates every grammar or control-character violation.
    *
    * The result is a `Secret` because a rendered module almost always contains a credential, and a type that
    * has to be unwrapped on purpose is the only reliable way to keep it out of a log line somebody adds
    * later.
    *
    * Validates `loginModule` (FQCN syntax), `flag` (closed `JaasFlag` grammar), every option name (strict
    * JAAS option identifier), and every option value against `forbiddenCharacters`, accumulating all errors
    * without echoing raw input or secret values.
    */
  def moduleAll(
      loginModule: String,
      flag: String,
      options: List[(String, JaasValue)]
  ): Either[NonEmptyList[ValidationError], Secret[String]] = {
    val loginModuleErrors = validateLoginModule(loginModule)
    val parsedFlag = JaasFlag.fromWire(flag)
    val flagErrors =
      if parsedFlag.isDefined then Nil
      else
        List(
          ValidationError.Format(
            "sasl.jaas.config.flag",
            s"one of ${JaasFlag.values.map(_.wire).mkString(", ")}",
            "<the configured value>"
          )
        )
    val optionErrors = validateOptions(options)

    NonEmptyList.fromList(loginModuleErrors ++ flagErrors ++ optionErrors) match {
      case Some(errors) => Left(errors)
      case None =>
        val renderedFlag = parsedFlag.fold(flag)(_.wire)
        Right(renderVerified(loginModule, renderedFlag, options))
    }
  }

  /** Typed-flag overload of [[moduleAll]]. */
  def moduleAll(
      loginModule: String,
      flag: JaasFlag,
      options: List[(String, JaasValue)]
  ): Either[NonEmptyList[ValidationError], Secret[String]] = {
    val errors = validateLoginModule(loginModule) ++ validateOptions(options)
    NonEmptyList.fromList(errors) match {
      case Some(nel) => Left(nel)
      case None => Right(renderVerified(loginModule, flag.wire, options))
    }
  }

  /** Renders `<loginModule> <flag> k="v" k2="v2";`, returning the first validation failure if any.
    *
    * Prefer [[moduleAll]] when accumulating all configuration errors together.
    */
  def module(
      loginModule: String,
      flag: String,
      options: List[(String, JaasValue)]
  ): Either[ValidationError, Secret[String]] =
    moduleAll(loginModule, flag, options).left.map(_.head)

  private def validateLoginModule(loginModule: String): List[ValidationError] =
    if LoginModulePattern.matches(loginModule) then Nil
    else
      List(
        ValidationError.Format(
          "sasl.jaas.config.loginModule",
          "a fully qualified Java class name",
          "<the configured value>"
        )
      )

  private def validateOptions(options: List[(String, JaasValue)]): List[ValidationError] =
    options.flatMap { (name, value) =>
      val nameValid = OptionNamePattern.matches(name)
      val nameErrors =
        if nameValid then Nil
        else
          List(
            ValidationError.Format(
              "sasl.jaas.config.optionName",
              "a valid JAAS option identifier starting with a letter or '_' and containing only letters, " +
                "digits, '.', '_' or '-'",
              "<the configured value>"
            )
          )

      val valueErrors =
        if value.raw.exists(forbiddenCharacters.contains) then {
          val field = if nameValid then s"sasl.jaas.config.$name" else "sasl.jaas.config.optionValue"
          List(
            ValidationError.Invariant(
              field,
              "must not contain a control character (a line break or a tab, most often pasted in by " +
                "accident): the JAAS grammar has no escape for one. Supply the value through the " +
                "cluster's `properties` override layer instead, where the quoting is yours to own"
            )
          )
        } else Nil

      nameErrors ++ valueErrors
    }

  private def renderVerified(
      loginModule: String,
      flag: String,
      options: List[(String, JaasValue)]
  ): Secret[String] = {
    val rendered = options
      .map((name, value) => s"$name=${quote(value.raw)}")
      .mkString(s"$loginModule $flag ", " ", ";")

    Secret(if options.isEmpty then s"$loginModule $flag;" else rendered)
  }
}
