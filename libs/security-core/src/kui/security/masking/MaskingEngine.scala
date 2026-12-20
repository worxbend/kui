package kui.security.masking

import scala.annotation.tailrec
import scala.util.matching.Regex

import cats.Eval
import io.circe.{parser, Json, JsonObject}

import kui.kernel.TopicName
import kui.kernel.serde.{PayloadKind, Target}

/** The masking rules, applied. Pure functions over `Json` and `String`, with no effect and no failure path.
  *
  * Every function here is total and the identity is a legal result, which is why none of them returns an
  * `Either`. The one dangerous case — a rule that matches nothing because of a typo — cannot be caught here
  * at all; it is caught at startup, where an unusable regex is a configuration error
  * (`kui.clusters[].masking[]`, `MaskingConfig`). `docs/operations/masking.md` is the operator's guide to
  * writing one; it exists as of wave 10, and the sentence that stood here for nine waves — saying the file
  * had never existed — is what it replaces.
  *
  * ## The application order
  *
  * A **JSON** value gets **every** matching rule, in configuration order. Two rules on the same field
  * compose, which is what lets an operator write "replace this field" and "mask everything else" and get
  * both.
  *
  * A **non-JSON** value gets the **first** matching rule's string form only. There is no meaningful way to
  * compose "remove" and "keep the last four characters" over a payload with no structure, and applying rules
  * in sequence to flat text produces results that depend on rule order in ways nobody can predict from
  * reading the configuration.
  *
  * This is Kafbat's order, kept so that a migrating operator's policies behave the way their old tool
  * behaved.
  *
  * ## Where it runs
  *
  * After deserialization and before any DTO leaves the service, including `originalValue` (ADR-023). This
  * object does not decide that — the browse use case does — but the placement is the entire point: a masked
  * field that is still readable in one response shape is not masked.
  */
object MaskingEngine {

  /** Pre-filtered masking rules scoped to one topic, avoiding repeated topic regex checks across records. */
  final class TopicMask private[masking] (
      keyRules: List[MaskingRule],
      valueRules: List[MaskingRule]
  ) {

    def applies(target: Target): Boolean = rulesFor(target).nonEmpty

    def maskJson(target: Target, json: Json): Json =
      maskJsonApplicable(rulesFor(target), json)

    def maskText(target: Target, text: String): String =
      maskTextApplicable(rulesFor(target), text)

    def maskPayload(target: Target, kind: PayloadKind, text: String): String =
      maskPayloadApplicable(rulesFor(target), kind, text)

    def maskHeaders(headers: Map[String, String]): Map[String, String] =
      maskHeadersApplicable(valueRules, headers)

    private def rulesFor(target: Target): List[MaskingRule] = target match {
      case Target.Key => keyRules
      case Target.Value => valueRules
    }
  }

  /** Pre-filters `rules` for a single topic so callers processing many records avoid re-evaluating topic
    * regexes per record.
    */
  def forTopic(rules: List[MaskingRule], topic: TopicName): TopicMask =
    new TopicMask(
      keyRules = rules.filter(scopeMatches(_, topic, Target.Key)),
      valueRules = rules.filter(scopeMatches(_, topic, Target.Value))
    )

  /** Whether any rule could apply to this topic and target.
    *
    * The fast path for the overwhelmingly common case of no rules at all. Without it every record would be
    * re-parsed and re-walked to discover there was nothing to do, which is the difference between masking
    * costing nothing on an unmasked topic and costing a JSON round trip per record.
    */
  def applies(rules: List[MaskingRule], topic: TopicName, target: Target): Boolean =
    rules.exists(scopeMatches(_, topic, target))

  /** All matching rules, in configuration order, applied to a JSON document. */
  def maskJson(rules: List[MaskingRule], topic: TopicName, target: Target, json: Json): Json =
    rules.foldLeft(json)((document, rule) =>
      if scopeMatches(rule, topic, target) then apply(rule, document) else document
    )

  /** The first matching rule's string form, for a payload that is not JSON. */
  def maskText(rules: List[MaskingRule], topic: TopicName, target: Target, text: String): String =
    rules.find(scopeMatches(_, topic, target)).fold(text)(rule => maskString(rule.kind, text))

  /** One decoded payload's text, masked, whichever of the two forms the serde said it is in.
    *
    * This is the entry point a *service* calls, and it exists so that a caller does not have to hold circe in
    * order to mask a record. `services/message` sees a `Decoded(text, kind, …)` and nothing else; making it
    * parse the text itself would put the parse, the fallback below and the re-serialisation in a layer that
    * ADR-041 rule A3 forbids JSON to, and would put a second copy of the choice between [[maskJson]] and
    * [[maskText]] next to every caller.
    *
    * ==Why the kind decides, and not a parse attempt==
    *
    * Trying `parse` first and treating anything that succeeds as JSON is wrong for a payload the serde
    * already called text: `42` and `true` are valid JSON documents, so a plain-text topic whose records
    * happen to be numbers would take the document path, and a whole-value rule would then render `42` as
    * `"**"` — quotes and all — where the text path renders `**`. The serde has already decided what it
    * produced; re-deciding here is how two layers come to disagree about the same record.
    *
    * ==The fallback, which is the part that matters==
    *
    * A payload labelled JSON that will not parse still gets the **text** form rather than being returned
    * untouched. That case is reachable — a serde reporting a kind it did not verify, a truncated document —
    * and the alternative is publishing in full the field the rule exists to hide, which is the one outcome
    * masking may never have. Masking too much is recoverable; masking nothing is not.
    */
  def maskPayload(
      rules: List[MaskingRule],
      topic: TopicName,
      target: Target,
      kind: PayloadKind,
      text: String
  ): String =
    kind match {
      case PayloadKind.Text => maskText(rules, topic, target, text)
      case PayloadKind.Json =>
        maskPayloadApplicable(rules.filter(scopeMatches(_, topic, target)), kind, text)
    }

  /** Header values, masked by header name against the same field rules, or against every header when a
    * whole-value rule (neither `fields` nor `fieldsNamePattern`) applies.
    *
    * Header names are matched the way field names are, because a header called `authorization` is exactly as
    * sensitive as a field called `authorization` and an operator should not have to say so twice. Whole-value
    * rules fail closed on record headers as well as payloads. A rule scoped to `topicKeysPattern` does not
    * apply: headers belong to the record, not to its key or its value, so only value-scoped and unscoped
    * rules reach them.
    */
  def maskHeaders(
      rules: List[MaskingRule],
      topic: TopicName,
      headers: Map[String, String]
  ): Map[String, String] =
    if rules.isEmpty || headers.isEmpty then headers
    else maskHeadersApplicable(rules.filter(scopeMatches(_, topic, Target.Value)), headers)

  private def maskJsonApplicable(applicable: List[MaskingRule], json: Json): Json =
    applicable.foldLeft(json)((document, rule) => apply(rule, document))

  private def maskTextApplicable(applicable: List[MaskingRule], text: String): String =
    applicable.headOption.fold(text)(rule => maskString(rule.kind, text))

  private def maskPayloadApplicable(
      applicable: List[MaskingRule],
      kind: PayloadKind,
      text: String
  ): String =
    if applicable.isEmpty then text
    else
      kind match {
        case PayloadKind.Text => maskTextApplicable(applicable, text)
        case PayloadKind.Json =>
          try
            parser.parse(text) match {
              case Right(json) => renderNoSpaces(maskJsonApplicable(applicable, json))
              case Left(_) => maskTextApplicable(applicable, text)
            }
          catch {
            case _: StackOverflowError => maskTextApplicable(applicable, text)
          }
      }

  private enum RenderStep {
    case Emit(json: Json)
    case ArrayNext(values: Vector[Json], index: Int)
    case ObjectNext(entries: Vector[(String, Json)], index: Int)
  }

  /** Stack-safe compact JSON serializer matching Circe's `Json.noSpaces` byte for byte.
    *
    * Circe 0.14's `Printer.noSpaces` recurses directly on the JVM call stack for nested arrays and objects,
    * which throws `StackOverflowError` on documents nested several thousand levels deep. Leaf encoding still
    * delegates to Circe so string escaping and number formatting stay identical.
    */
  private[masking] def renderNoSpaces(root: Json): String = {
    val sb = new java.lang.StringBuilder()

    @tailrec
    def loop(stack: List[RenderStep]): Unit =
      stack match {
        case Nil => ()
        case RenderStep.Emit(json) :: rest =>
          val next = json.fold(
            jsonNull = {
              val _ = sb.append("null")
              rest
            },
            jsonBoolean = flag => {
              val _ = sb.append(if flag then "true" else "false")
              rest
            },
            jsonNumber = _ => {
              val _ = sb.append(json.noSpaces)
              rest
            },
            jsonString = _ => {
              val _ = sb.append(json.noSpaces)
              rest
            },
            jsonArray = values =>
              if values.isEmpty then {
                val _ = sb.append("[]")
                rest
              } else {
                val _ = sb.append('[')
                RenderStep.Emit(values(0)) :: RenderStep.ArrayNext(values, 1) :: rest
              },
            jsonObject = obj => {
              val entries = obj.toVector
              if entries.isEmpty then {
                val _ = sb.append("{}")
                rest
              } else {
                val first = entries(0)
                val _ = sb.append('{').append(Json.fromString(first._1).noSpaces).append(':')
                RenderStep.Emit(first._2) :: RenderStep.ObjectNext(entries, 1) :: rest
              }
            }
          )
          loop(next)
        case RenderStep.ArrayNext(values, index) :: rest =>
          if index >= values.length then {
            val _ = sb.append(']')
            loop(rest)
          } else {
            val _ = sb.append(',')
            loop(RenderStep.Emit(values(index)) :: RenderStep.ArrayNext(values, index + 1) :: rest)
          }
        case RenderStep.ObjectNext(entries, index) :: rest =>
          if index >= entries.length then {
            val _ = sb.append('}')
            loop(rest)
          } else {
            val entry = entries(index)
            val _ = sb.append(',').append(Json.fromString(entry._1).noSpaces).append(':')
            loop(RenderStep.Emit(entry._2) :: RenderStep.ObjectNext(entries, index + 1) :: rest)
          }
      }

    loop(List(RenderStep.Emit(root)))
    sb.toString
  }

  private def maskHeadersApplicable(
      applicable: List[MaskingRule],
      headers: Map[String, String]
  ): Map[String, String] =
    if applicable.isEmpty || headers.isEmpty then headers
    else
      headers.flatMap { (name, value) =>
        @tailrec
        def applyRules(remaining: List[MaskingRule], current: String): Option[String] =
          remaining match {
            case Nil => Some(current)
            case rule :: tail =>
              if !(isWholeValueRule(rule) || fieldMatches(rule, name)) then applyRules(tail, current)
              // `Remove` on a header drops the header entirely, matching what it does to an object key.
              else if rule.kind == MaskingKind.Remove then None
              else applyRules(tail, maskString(rule.kind, current))
          }

        applyRules(applicable, value).map(name -> _)
      }

  // -------------------------------------------------------------------------------------------
  // scope
  // -------------------------------------------------------------------------------------------

  /** Which topics and which half of a record a rule reaches.
    *
    * The two patterns behave as a pair, not independently:
    *
    *   - **Neither set** — the rule applies to keys and values of every topic. That is what makes "mask
    *     `cardNumber` wherever it appears" writable in one line, which matters because the topics a field
    *     appears in are exactly the ones the operator has not thought of yet.
    *   - **One set** — the rule applies to that half only, on the topics the pattern names. An operator who
    *     wrote `topicKeysPattern` and nothing else meant the keys; reading the absent `topicValuesPattern` as
    *     "every value everywhere" would mask far more than they asked for, and masking too much is a silent,
    *     hard-to-notice kind of wrong.
    *   - **Both set** — each half is scoped by its own pattern.
    */
  /** Matches `regex` against `input`, failing closed (`true`, toward masking) if the JVM regex engine
    * exhausts its call stack on a long input against a recursive alternation pattern.
    */
  private def matchesFailClosed(regex: Regex, input: String): Boolean =
    try regex.matches(input)
    catch {
      case _: StackOverflowError => true
    }

  private def scopeMatches(rule: MaskingRule, topic: TopicName, target: Target): Boolean = {
    val unscoped = rule.topicKeysPattern.isEmpty && rule.topicValuesPattern.isEmpty
    val pattern = target match {
      case Target.Key => rule.topicKeysPattern
      case Target.Value => rule.topicValuesPattern
    }
    unscoped || pattern.exists(matchesFailClosed(_, topic.value))
  }

  /** Whether a rule applies to a field of this name.
    *
    * A rule with neither `fields` nor `fieldsNamePattern` matches nothing *by name* — it applies to the whole
    * value instead, which [[apply]] handles before it ever walks into the document. When both are set
    * programmatically, either match applies (failing closed toward masking).
    */
  private def fieldMatches(rule: MaskingRule, name: String): Boolean =
    rule.fieldSet.exists(_.contains(name)) ||
      rule.fieldsNamePattern.exists(matchesFailClosed(_, name))

  private def isWholeValueRule(rule: MaskingRule): Boolean =
    rule.fields.isEmpty && rule.fieldsNamePattern.isEmpty

  // -------------------------------------------------------------------------------------------
  // the walk
  // -------------------------------------------------------------------------------------------

  private def apply(rule: MaskingRule, json: Json): Json =
    if isWholeValueRule(rule) then maskLeaf(rule.kind, json).value.getOrElse(Json.Null)
    else walk(rule, json).value

  /** Objects and arrays, to any depth.
    *
    * Trampolined on `cats.Eval` so arbitrarily deep JSON documents cannot exhaust the JVM call stack, and
    * terminating without a depth counter because `Json` is a finite tree.
    */
  private def walk(rule: MaskingRule, json: Json): Eval[Json] =
    json.fold(
      jsonNull = Eval.now(json),
      jsonBoolean = _ => Eval.now(json),
      jsonNumber = _ => Eval.now(json),
      jsonString = _ => Eval.now(json),
      jsonArray = values => walkArray(rule, values, json),
      jsonObject = obj => walkObject(rule, obj, json)
    )

  private def walkArray(rule: MaskingRule, values: Vector[Json], original: Json): Eval[Json] = {
    val len = values.length
    def loop(index: Int, changed: Boolean, reversed: List[Json]): Eval[Json] =
      if index >= len then
        if !changed then Eval.now(original)
        else Eval.now(Json.fromValues(reversed.reverse))
      else {
        val current = values(index)
        Eval.defer(walk(rule, current)).flatMap { walked =>
          if changed then loop(index + 1, changed = true, walked :: reversed)
          else if walked eq current then loop(index + 1, changed = false, reversed)
          else loop(index + 1, changed = true, walked :: prependPrefix(values, 0, index, Nil))
        }
      }
    loop(0, changed = false, Nil)
  }

  private def walkObject(rule: MaskingRule, obj: JsonObject, original: Json): Eval[Json] = {
    val entries = obj.toVector
    val len = entries.length
    def loop(index: Int, changed: Boolean, reversed: List[(String, Json)]): Eval[Json] =
      if index >= len then
        if !changed then Eval.now(original)
        else Eval.now(Json.fromJsonObject(JsonObject.fromIterable(reversed.reverse)))
      else {
        val entry = entries(index)
        val name = entry._1
        val value = entry._2
        if fieldMatches(rule, name) then
          Eval.defer(maskLeaf(rule.kind, value)).flatMap {
            case Some(masked) =>
              if changed then loop(index + 1, changed = true, (name -> masked) :: reversed)
              else if masked eq value then loop(index + 1, changed = false, reversed)
              else
                loop(
                  index + 1,
                  changed = true,
                  (name -> masked) :: prependPrefix(entries, 0, index, Nil)
                )
            case None =>
              val base = if changed then reversed else prependPrefix(entries, 0, index, Nil)
              loop(index + 1, changed = true, base)
          }
        else
          Eval.defer(walk(rule, value)).flatMap { walked =>
            if changed then loop(index + 1, changed = true, (name -> walked) :: reversed)
            else if walked eq value then loop(index + 1, changed = false, reversed)
            else
              loop(
                index + 1,
                changed = true,
                (name -> walked) :: prependPrefix(entries, 0, index, Nil)
              )
          }
      }
    loop(0, changed = false, Nil)
  }

  @tailrec
  private def prependPrefix[A](items: Vector[A], index: Int, end: Int, acc: List[A]): List[A] =
    if index >= end then acc
    else prependPrefix(items, index + 1, end, items(index) :: acc)

  /** One matched value.
    *
    * `None` means "this entry disappears": the key is deleted from its object, or the element is dropped from
    * its array. Every other kind produces a value, and a masked or replaced value is always a JSON string —
    * masking a number and keeping it a number would either change its magnitude or fail to hide it.
    */
  private def maskLeaf(kind: MaskingKind, value: Json): Eval[Option[Json]] =
    kind match {
      case MaskingKind.Remove => Eval.now(None)
      case MaskingKind.Replace(replacement) => Eval.now(Some(Json.fromString(replacement)))
      case mask @ MaskingKind.Mask(_, _) =>
        // A matched object or array is masked leaf by leaf rather than flattened to its JSON text: replacing
        // `{"a":"secret"}` with `*************` would tell the reader how long the document was, and would
        // turn an object into a string in a way that breaks the table view's flattener two layers away.
        maskJsonValue(mask, value).map(Some(_))
    }

  private def maskJsonValue(mask: MaskingKind.Mask, value: Json): Eval[Json] =
    value.fold(
      jsonNull = Eval.now(value),
      jsonBoolean = flag => Eval.now(Json.fromString(maskKeepingEnds(flag.toString, mask))),
      jsonNumber = number => Eval.now(Json.fromString(maskKeepingEnds(number.toString, mask))),
      jsonString = text => Eval.now(Json.fromString(maskKeepingEnds(text, mask))),
      jsonArray = values => traverseEval(values)(v => maskJsonValue(mask, v)).map(Json.fromValues),
      jsonObject = obj =>
        traverseEval(obj.toVector)(entry => maskJsonValue(mask, entry._2).map(entry._1 -> _))
          .map(entries => Json.fromJsonObject(JsonObject.fromIterable(entries)))
    )

  private def traverseEval[A, B](items: Vector[A])(f: A => Eval[B]): Eval[List[B]] = {
    val len = items.length
    def loop(index: Int, reversed: List[B]): Eval[List[B]] =
      if index >= len then Eval.now(reversed.reverse)
      else Eval.defer(f(items(index))).flatMap(mapped => loop(index + 1, mapped :: reversed))
    loop(0, Nil)
  }

  /** The string form of a rule, which is what a non-JSON payload and a header value get.
    *
    * Characters, not bytes, and code points, not `Char`s. Masking half of an emoji produces invalid text,
    * which then fails JSON encoding two layers away — in the response, long after anyone could connect the
    * failure to the rule that caused it.
    */
  private[masking] def maskString(kind: MaskingKind, text: String): String =
    kind match {
      case MaskingKind.Remove => ""
      case MaskingKind.Replace(replacement) => replacement
      case mask @ MaskingKind.Mask(_, _) => maskKeepingEnds(text, mask)
    }

  /** A mask whose kept ends leave nothing to mask masks the **whole** value.
    *
    * This is the fail-safe direction, and it is the direction this file argues for everywhere else:
    * [[maskPayload]]'s own rule is that *masking too much is recoverable and masking nothing is not*. The
    * branch used to return `text` — the input, in full, from a rule whose author wrote it to hide the input.
    *
    * It was reachable from a configuration file, which is why it is repaired here and not only at the loader.
    * `MaskingConfig.MaxKeep` bounds each end at 20 and the bound was enforced per end, so
    * `keep: {prefix: 20, suffix: 20}` loaded and returned a sixteen-digit card number untouched; the loader
    * now refuses that pair as well. But `KeepEnds` is a plain pair of `Int`s that any caller can build —
    * `MaskingRule.onFields(MaskingKind.Mask("*", KeepEnds(8, 8)), "pin")` in code reaches this function
    * without passing a loader at all — and a four-character `last4` under an honest `keep: {suffix: 4}`
    * reaches it on every record. The engine is where the guarantee has to hold.
    *
    * The result is still never longer than the input: every kept end is dropped and one replacement code
    * point is written per input code point.
    */
  private def maskKeepingEnds(text: String, mask: MaskingKind.Mask): String = {
    val keep = mask.keep
    val total = countCodePoints(text, 0, 0)
    val prefix = keep.prefix.max(0).min(total)
    // If the two kept ends would overlap, the suffix yields: keeping more than the input has would mean
    // returning the input unmasked, and a rule that silently does nothing is worse than one that masks
    // more than its author intended.
    val suffix = keep.suffix.max(0).min(total - prefix)
    val maskedCount = total - prefix - suffix
    val cycle = mask.replacementCycle
    val rawLength = mask.replacementChars.length

    if maskedCount <= 0 then replacementFor(cycle, rawLength, total)
    else {
      val prefixEnd = offsetOfCodePoint(text, 0, prefix)
      val suffixStart = offsetOfCodePoint(text, prefixEnd, maskedCount)
      val estimated = math
        .min(
          Int.MaxValue.toLong,
          prefixEnd.toLong + (text.length - suffixStart).toLong +
            replacementCharLength(cycle, rawLength, maskedCount).toLong
        )
        .toInt
      val sb = new java.lang.StringBuilder(estimated)
      val _ = sb.append(text, 0, prefixEnd)
      appendReplacement(sb, cycle, maskedCount)
      val _ = sb.append(text, suffixStart, text.length)
      sb.toString
    }
  }

  /** `count` replacement code points, cycling through `cycle`.
    *
    * Cycling is Kafbat's behaviour, and it is one replacement code point per masked input code point — never
    * more — which is what keeps the result no longer than the input.
    */
  private def replacementFor(cycle: Vector[String], rawLength: Int, count: Int): String =
    if count <= 0 then ""
    else {
      val sb = new java.lang.StringBuilder(replacementCharLength(cycle, rawLength, count))
      appendReplacement(sb, cycle, count)
      sb.toString
    }

  private[masking] def computeReplacementCycle(chars: String): Vector[String] =
    if chars.isEmpty then Vector("*")
    else codePointStrings(chars)

  private def replacementCharLength(cycle: Vector[String], rawLength: Int, count: Int): Int = {
    val cycleLen = cycle.length
    val unitChars = if rawLength == 0 then 1 else rawLength
    val full = (count.toLong / cycleLen.toLong) * unitChars.toLong
    val rem = count % cycleLen
    val tail = (0 until rem).foldLeft(0L)((acc, index) => acc + cycle(index).length.toLong)
    math.min(Int.MaxValue.toLong, full + tail).toInt
  }

  private def appendReplacement(sb: java.lang.StringBuilder, cycle: Vector[String], count: Int): Unit =
    if cycle.length == 1 then appendRepeated(sb, cycle(0), count)
    else appendCycle(sb, cycle, 0, count)

  @tailrec
  private def appendRepeated(sb: java.lang.StringBuilder, piece: String, remaining: Int): Unit =
    if remaining <= 0 then ()
    else {
      val _ = sb.append(piece)
      appendRepeated(sb, piece, remaining - 1)
    }

  @tailrec
  private def appendCycle(
      sb: java.lang.StringBuilder,
      cycle: Vector[String],
      index: Int,
      count: Int
  ): Unit =
    if index >= count then ()
    else {
      val _ = sb.append(cycle(index % cycle.length))
      appendCycle(sb, cycle, index + 1, count)
    }

  @tailrec
  private def countCodePoints(text: String, charIndex: Int, count: Int): Int =
    if charIndex >= text.length then count
    else countCodePoints(text, charIndex + Character.charCount(text.codePointAt(charIndex)), count + 1)

  @tailrec
  private def offsetOfCodePoint(text: String, charIndex: Int, remaining: Int): Int =
    if remaining <= 0 || charIndex >= text.length then charIndex
    else offsetOfCodePoint(text, charIndex + Character.charCount(text.codePointAt(charIndex)), remaining - 1)

  /** Code points, not `Char`s. A `Char` is half of an emoji, and half of an emoji is invalid text.
    *
    * Walked with `unfold` rather than `String.codePoints()`. That method returns a
    * `java.util.stream.IntStream` and Scala.js has no `java.util.stream` at all: this module is
    * cross-compiled, so the obvious one-liner compiles perfectly on the JVM and fails at *link* time for the
    * browser build — which is only discovered by running the JS suite, not by compiling. `codePointAt` and
    * `charCount` exist on both platforms.
    */
  private def codePointStrings(text: String): Vector[String] =
    Vector.unfold(0) { index =>
      Option.when(index < text.length) {
        val len = Character.charCount(text.codePointAt(index))
        (text.substring(index, index + len), index + len)
      }
    }
}
