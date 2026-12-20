package kui.security

import scala.annotation.tailrec

/** Single-pass syntactic ReDoS backtracking static analyzer shared by RBAC and masking startup diagnostics.
  *
  * Scans a regular expression linearly for repetition quantifiers (`*`, `+`, or `{m,n}` with upper bound > 1
  * or unbounded) applied to a group that contains a variable repetition quantifier or overlapping alternation
  * branches — `(a+)+`, `(a*)*`, `((a+))+`, `(a+b?)+`, `(a{1,5})+`, `(a|a)*` — while respecting backslash
  * escapes (`\Q...\E` included) and `[...]` character classes so literal characters like `(foo\+)+` or
  * `([a-z+])+` do not false-positive.
  */
private[security] object RegexBacktracking {

  def warnings(raw: String): List[String] =
    if hasCatastrophicBacktracking(raw) then
      List(
        s"'$raw' nests one quantifier inside another, which can take exponential time to fail to match; " +
          "consider rewriting it, for example 'orders-.*' rather than '(orders-)+.*'"
      )
    else List.empty

  def hasCatastrophicBacktracking(raw: String): Boolean = {
    val len = raw.length

    @tailrec
    def scan(index: Int, stack: List[GroupFrame]): Boolean =
      if index >= len then false
      else
        raw.charAt(index) match {
          case '\\' => scan(skipEscape(raw, index), stack)
          case '[' => scan(scanCharClass(raw, index + 1), stack)
          case '(' =>
            val bodyStart = skipGroupHeader(raw, index + 1)
            val frame = GroupFrame(hasRiskyInner = false, branchStart = bodyStart, completedBranches = Nil)
            scan(bodyStart, frame :: stack)
          case '|' =>
            scan(index + 1, onAlternation(raw, index, stack))
          case ')' =>
            onGroupClose(raw, index, stack) match {
              case ScanStep.Catastrophic => true
              case ScanStep.Continue(nextIndex, nextStack) => scan(nextIndex, nextStack)
            }
          case '*' | '+' | '?' | '{' =>
            val step = onQuantifier(raw, index, stack)
            scan(step.nextIndex, step.stack)
          case _ =>
            scan(index + 1, stack)
        }

    scan(0, Nil)
  }

  final private case class GroupFrame(
      hasRiskyInner: Boolean,
      branchStart: Int,
      completedBranches: List[String]
  )

  final private case class Quantifier(
      nextIndex: Int,
      isInnerRepetition: Boolean,
      isOuterRepetition: Boolean
  )

  private enum ScanStep {
    case Catastrophic
    case Continue(nextIndex: Int, stack: List[GroupFrame])
  }

  private def scanCharClass(raw: String, start: Int): Int = {
    val len = raw.length

    @tailrec
    def loop(index: Int, classStart: Int): Int =
      if index >= len then len
      else
        raw.charAt(index) match {
          case '\\' => loop(skipEscape(raw, index), classStart)
          case '^' if index == classStart => loop(index + 1, classStart + 1)
          case ']' if index > classStart => index + 1
          case _ => loop(index + 1, classStart)
        }

    loop(start, start)
  }

  private def onAlternation(raw: String, index: Int, stack: List[GroupFrame]): List[GroupFrame] =
    stack match {
      case top :: rest =>
        val branch = raw.substring(top.branchStart, index)
        val updated =
          top.copy(branchStart = index + 1, completedBranches = branch :: top.completedBranches)
        updated :: rest
      case Nil =>
        Nil
    }

  private def onGroupClose(raw: String, index: Int, stack: List[GroupFrame]): ScanStep =
    stack match {
      case Nil => ScanStep.Continue(index + 1, Nil)
      case top :: rest =>
        val branches =
          if top.completedBranches.isEmpty then Nil
          else raw.substring(top.branchStart, index) :: top.completedBranches
        val groupRisky = top.hasRiskyInner || hasOverlappingBranches(branches)
        parseQuantifier(raw, index + 1) match {
          case Some(q) if groupRisky && q.isOuterRepetition =>
            ScanStep.Catastrophic
          case Some(q) =>
            val updatedRest = if groupRisky || q.isInnerRepetition then markTopRisky(rest) else rest
            ScanStep.Continue(q.nextIndex, updatedRest)
          case None =>
            val updatedRest = if groupRisky then markTopRisky(rest) else rest
            ScanStep.Continue(index + 1, updatedRest)
        }
    }

  private def onQuantifier(raw: String, index: Int, stack: List[GroupFrame]): ScanStep.Continue =
    parseQuantifier(raw, index) match {
      case Some(q) =>
        val updatedStack = if q.isInnerRepetition then markTopRisky(stack) else stack
        ScanStep.Continue(q.nextIndex, updatedStack)
      case None =>
        ScanStep.Continue(index + 1, stack)
    }

  private def markTopRisky(stack: List[GroupFrame]): List[GroupFrame] =
    stack match {
      case top :: rest if !top.hasRiskyInner => top.copy(hasRiskyInner = true) :: rest
      case other => other
    }

  private def skipEscape(raw: String, backslashIndex: Int): Int = {
    val len = raw.length
    if backslashIndex + 1 >= len then len
    else if raw.charAt(backslashIndex + 1) == 'Q' then {
      val endQuote = raw.indexOf("\\E", backslashIndex + 2)
      if endQuote < 0 then len else endQuote + 2
    } else backslashIndex + 2
  }

  private def skipGroupHeader(raw: String, afterParen: Int): Int = {
    val len = raw.length
    if afterParen >= len || raw.charAt(afterParen) != '?' then afterParen
    else if afterParen + 1 >= len then afterParen
    else
      raw.charAt(afterParen + 1) match {
        case ':' | '=' | '!' | '>' => afterParen + 2
        case '<' =>
          if afterParen + 2 < len && (raw.charAt(afterParen + 2) == '=' || raw.charAt(afterParen + 2) == '!')
          then afterParen + 3
          else {
            @tailrec
            def findClose(i: Int): Int =
              if i >= len || raw.charAt(i) == ')' then afterParen
              else if raw.charAt(i) == '>' then i + 1
              else findClose(i + 1)
            findClose(afterParen + 2)
          }
        case _ =>
          @tailrec
          def findFlagColon(i: Int): Int =
            if i >= len then afterParen
            else
              raw.charAt(i) match {
                case ':' => i + 1
                case 'i' | 'd' | 'm' | 's' | 'u' | 'x' | 'U' | '-' => findFlagColon(i + 1)
                case _ => afterParen
              }
          findFlagColon(afterParen + 1)
      }
  }

  private def consumeQuantifierModifier(raw: String, index: Int): Int =
    if index < raw.length && (raw.charAt(index) == '?' || raw.charAt(index) == '+') then index + 1
    else index

  /** Parses a quantifier at `index`, classifying whether it repeats inside or outside a group. */
  private def parseQuantifier(raw: String, index: Int): Option[Quantifier] = {
    val len = raw.length
    if index >= len then None
    else
      raw.charAt(index) match {
        case '*' | '+' =>
          Some(
            Quantifier(
              nextIndex = consumeQuantifierModifier(raw, index + 1),
              isInnerRepetition = true,
              isOuterRepetition = true
            )
          )
        case '?' =>
          Some(
            Quantifier(
              nextIndex = consumeQuantifierModifier(raw, index + 1),
              isInnerRepetition = false,
              isOuterRepetition = false
            )
          )
        case '{' =>
          parseBraceQuantifier(raw, index + 1)
        case _ =>
          None
      }
  }

  private def isAsciiDigit(ch: Char): Boolean = ch >= '0' && ch <= '9'

  @tailrec
  private def parseCappedDigits(raw: String, index: Int, acc: Int): (Int, Int) =
    if index < raw.length && isAsciiDigit(raw.charAt(index)) then {
      val digit = raw.charAt(index) - '0'
      val next =
        if acc > (Int.MaxValue - digit) / 10 then Int.MaxValue
        else acc * 10 + digit
      parseCappedDigits(raw, index + 1, next)
    } else (index, acc)

  private def parseBraceQuantifier(raw: String, start: Int): Option[Quantifier] = {
    val len = raw.length
    if start >= len || !isAsciiDigit(raw.charAt(start)) then None
    else {
      val first = parseCappedDigits(raw, start, 0)
      val afterMin = first._1
      val min = first._2
      if afterMin >= len then None
      else
        raw.charAt(afterMin) match {
          case '}' =>
            Some(
              Quantifier(
                nextIndex = consumeQuantifierModifier(raw, afterMin + 1),
                isInnerRepetition = false,
                isOuterRepetition = min > 1
              )
            )
          case ',' =>
            val afterComma = afterMin + 1
            if afterComma >= len then None
            else if raw.charAt(afterComma) == '}' then
              Some(
                Quantifier(
                  nextIndex = consumeQuantifierModifier(raw, afterComma + 1),
                  isInnerRepetition = true,
                  isOuterRepetition = true
                )
              )
            else if isAsciiDigit(raw.charAt(afterComma)) then {
              val second = parseCappedDigits(raw, afterComma, 0)
              val afterMax = second._1
              val max = second._2
              if afterMax < len && raw.charAt(afterMax) == '}' && max >= min then
                Some(
                  Quantifier(
                    nextIndex = consumeQuantifierModifier(raw, afterMax + 1),
                    isInnerRepetition = max > 1 && max > min,
                    isOuterRepetition = max > 1
                  )
                )
              else None
            } else None
          case _ =>
            None
        }
    }
  }

  private def hasOverlappingBranches(branches: List[String]): Boolean =
    if branches.size < 2 then false
    else if branches.contains(".") then true
    else {
      val sorted = branches.sorted
      @tailrec
      def checkAdjacent(remaining: List[String]): Boolean =
        remaining match {
          case first :: second :: tail =>
            if first == second || (first.nonEmpty && second.startsWith(first)) then true
            else checkAdjacent(second :: tail)
          case _ => false
        }
      checkAdjacent(sorted)
    }
}
