package kui.ksql.infrastructure

import scala.annotation.tailrec

import kui.config.ClientPropertyOverrides

/** Lexer-aware secret redaction for ksqlDB statements before they enter the audit log.
  *
  * ksqlDB statements can carry inline credentials in connector property maps (`CREATE SOURCE/SINK CONNECTOR
  * ... WITH ('connection.password' = '...', 'sasl.jaas.config' = '...')`) and session overrides (`SET
  * 'ksql.schema.registry.basic.auth.user.info' = 'user:secret';`). This pass scans SQL tokens — respecting
  * single/double/backtick quotes, SQL doubled-quote escapes (`''`), and `--` / `/* ... */` comments — and
  * replaces only the single-quoted literal values assigned to secret-matching keys inside `WITH (...)` and
  * `SET <key> = '<value>'` clauses with `'***'`. Non-secret statements are returned verbatim.
  */
object KsqlStatementRedactor {

  private val RedactedLiteral: String = "'***'"

  private enum Token {
    case Word(start: Int, end: Int, raw: String)
    case Quoted(start: Int, end: Int, unquoted: String, quote: Char)
    case Punct(start: Int, end: Int, ch: Char)
  }

  final private case class Span(start: Int, end: Int)

  def redact(statement: String): String = {
    val tokens = tokenize(statement)
    val spans = collectSecretValueSpans(tokens)
    if spans.isEmpty then statement
    else applyRedactions(statement, spans)
  }

  private def applyRedactions(statement: String, spans: Vector[Span]): String = {
    val builder = new java.lang.StringBuilder(statement.length)

    @tailrec
    def loop(index: Int, cursor: Int): String =
      if index >= spans.length then {
        val _ = builder.append(statement, cursor, statement.length)
        builder.toString
      } else {
        val span = spans(index)
        val _ = builder.append(statement, cursor, span.start)
        val _ = builder.append(RedactedLiteral)
        loop(index + 1, span.end)
      }

    loop(0, 0)
  }

  private def keyName(token: Token): Option[String] =
    token match {
      case Token.Word(_, _, raw) => Some(raw)
      case Token.Quoted(_, _, unquoted, _) => Some(unquoted)
      case Token.Punct(_, _, _) => None
    }

  private def isSecretProperty(name: String): Boolean =
    ClientPropertyOverrides.isSecretKey(name)

  private def collectSecretValueSpans(tokens: Vector[Token]): Vector[Span] = {
    val acc = Vector.newBuilder[Span]

    @tailrec
    def scanWithClause(index: Int, depth: Int): Int =
      if index >= tokens.length || depth <= 0 then index
      else
        tokens(index) match {
          case Token.Punct(_, _, '(') =>
            scanWithClause(index + 1, depth + 1)
          case Token.Punct(_, _, ')') =>
            if depth == 1 then index + 1
            else scanWithClause(index + 1, depth - 1)
          case candidate if depth == 1 && index + 2 < tokens.length =>
            (keyName(candidate), tokens(index + 1), tokens(index + 2)) match {
              case (Some(name), Token.Punct(_, _, '='), Token.Quoted(vStart, vEnd, _, '\'')) =>
                if isSecretProperty(name) then {
                  val _ = acc.addOne(Span(vStart, vEnd))
                }
                scanWithClause(index + 3, depth)
              case _ =>
                scanWithClause(index + 1, depth)
            }
          case _ =>
            scanWithClause(index + 1, depth)
        }

    @tailrec
    def scan(index: Int): Vector[Span] =
      if index >= tokens.length then acc.result()
      else
        tokens(index) match {
          case Token.Word(_, _, raw) if raw.equalsIgnoreCase("SET") && index + 3 < tokens.length =>
            (keyName(tokens(index + 1)), tokens(index + 2), tokens(index + 3)) match {
              case (Some(name), Token.Punct(_, _, '='), Token.Quoted(vStart, vEnd, _, '\'')) =>
                if isSecretProperty(name) then {
                  val _ = acc.addOne(Span(vStart, vEnd))
                }
                scan(index + 4)
              case _ =>
                scan(index + 1)
            }

          case Token.Word(_, _, raw) if raw.equalsIgnoreCase("WITH") && index + 1 < tokens.length =>
            tokens(index + 1) match {
              case Token.Punct(_, _, '(') =>
                val afterWith = scanWithClause(index + 2, 1)
                scan(afterWith)
              case _ =>
                scan(index + 1)
            }

          case _ =>
            scan(index + 1)
        }

    scan(0)
  }

  private def tokenize(input: String): Vector[Token] = {
    val len = input.length
    val acc = Vector.newBuilder[Token]

    @tailrec
    def skipLineComment(i: Int): Int =
      if i >= len then len
      else if input.charAt(i) == '\n' then i + 1
      else skipLineComment(i + 1)

    @tailrec
    def skipBlockComment(i: Int): Int =
      if i + 1 >= len then len
      else if input.charAt(i) == '*' && input.charAt(i + 1) == '/' then i + 2
      else skipBlockComment(i + 1)

    def readQuoted(start: Int, quote: Char): (Token.Quoted, Int) = {
      val content = new java.lang.StringBuilder()

      @tailrec
      def loop(i: Int): (Token.Quoted, Int) =
        if i >= len then (Token.Quoted(start, len, content.toString, quote), len)
        else {
          val ch = input.charAt(i)
          if ch == quote then
            if i + 1 < len && input.charAt(i + 1) == quote then {
              val _ = content.append(quote)
              loop(i + 2)
            } else (Token.Quoted(start, i + 1, content.toString, quote), i + 1)
          else {
            val _ = content.append(ch)
            loop(i + 1)
          }
        }

      loop(start + 1)
    }

    @tailrec
    def wordEnd(i: Int): Int =
      if i >= len then len
      else {
        val ch = input.charAt(i)
        if ch.isLetterOrDigit || ch == '_' || ch == '.' ||
          (ch == '-' && !(i + 1 < len && input.charAt(i + 1) == '-'))
        then wordEnd(i + 1)
        else i
      }

    @tailrec
    def loop(i: Int): Vector[Token] =
      if i >= len then acc.result()
      else {
        val ch = input.charAt(i)
        if ch.isWhitespace then loop(i + 1)
        else if ch == '-' && i + 1 < len && input.charAt(i + 1) == '-' then loop(skipLineComment(i + 2))
        else if ch == '/' && i + 1 < len && input.charAt(i + 1) == '*' then loop(skipBlockComment(i + 2))
        else if ch == '\'' || ch == '"' || ch == '`' then {
          val next = readQuoted(i, ch)
          val _ = acc.addOne(next._1)
          loop(next._2)
        } else if ch.isLetter || ch == '_' then {
          val end = wordEnd(i + 1)
          val _ = acc.addOne(Token.Word(i, end, input.substring(i, end)))
          loop(end)
        } else {
          val _ = acc.addOne(Token.Punct(i, i + 1, ch))
          loop(i + 1)
        }
      }

    loop(0)
  }
}
