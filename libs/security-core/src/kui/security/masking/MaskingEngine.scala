package kui.security.masking

import scala.annotation.tailrec
import scala.collection.mutable
import scala.util.matching.Regex

import cats.Eval
import io.circe.{parser, Json, JsonNumber, JsonObject}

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

    /** Masks a single header by name against this topic's value-scoped masking rules, returning `None` when a
      * `Remove` rule drops the header.
      */
    def maskHeader(name: String, value: String): Option[String] =
      if valueRules.isEmpty then Some(value)
      else maskHeaderApplicable(valueRules, name, value)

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

  /** Masks a payload that is not JSON, failing closed when field-scoped rules cannot isolate fields. */
  def maskText(rules: List[MaskingRule], topic: TopicName, target: Target, text: String): String =
    maskTextApplicable(rules.filter(scopeMatches(_, topic, target)), text)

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
    * A payload labelled JSON that will not parse (or overflows the parser stack) fails closed rather than
    * being returned untouched: if any applicable rule is `Remove`, it yields `""`; otherwise it applies the
    * first applicable rule with `KeepEnds.none` forced for `Mask` so zero raw JSON bytes survive when field
    * boundaries cannot be parsed. That case is reachable — a serde reporting a kind it did not verify, a
    * truncated or deeply nested document — and the alternative is publishing in full the field the rule
    * exists to hide, which is the one outcome masking may never have. Masking too much is recoverable;
    * masking nothing is not.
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
    // Security (SEC-18): if any applicable rule is field-scoped (`fields` or `fieldsNamePattern`),
    // a caller who overrode the serde to String/Base64/Hex (`PayloadKind.Text`) cannot isolate fields
    // and must fail closed with `KeepEnds.none` and `Remove` precedence (matching unparseable JSON),
    // rather than revealing raw leading/trailing JSON characters via `keep.prefix`/`keep.suffix`.
    if applicable.exists(rule => rule.fields.isDefined || rule.fieldsNamePattern.isDefined) then
      maskUnparseableJson(applicable, text)
    else applicable.headOption.fold(text)(rule => maskString(rule.kind, text))

  private def maskUnparseableJson(applicable: List[MaskingRule], text: String): String =
    if applicable.exists(_.kind == MaskingKind.Remove) then ""
    else
      applicable.headOption.fold(text) { rule =>
        rule.kind match {
          case MaskingKind.Remove => ""
          case MaskingKind.Replace(replacement) => replacement
          case mask @ MaskingKind.Mask(chars, keep) =>
            val strictMask: MaskingKind.Mask =
              if keep == KeepEnds.none then mask else MaskingKind.Mask(chars, KeepEnds.none)
            maskKeepingEnds(text, strictMask)
        }
      }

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
              case Right(json) =>
                renderNoSpacesWithCapacity(maskJsonApplicable(applicable, json), text.length)
              case Left(_) => maskUnparseableJson(applicable, text)
            }
          catch {
            case _: StackOverflowError => maskUnparseableJson(applicable, text)
          }
      }

  private val HexDigits: String = "0123456789abcdef"

  private enum RenderStep {
    case Emit(json: Json)
    case ArrayNext(iter: Iterator[Json])
    case ObjectNext(iter: Iterator[(String, Json)])
    case CloseArray
    case CloseObject
  }

  /** Stack-safe compact JSON serializer matching Circe's `Json.noSpaces` byte for byte.
    *
    * Circe 0.14's `Printer.noSpaces` recurses directly on the JVM call stack for nested arrays and objects,
    * which throws `StackOverflowError` on documents nested several thousand levels deep. Numbers and strings
    * are written directly into the target `StringBuilder` using Circe 0.14's exact escaping rules.
    */
  private[masking] def renderNoSpaces(root: Json): String =
    renderNoSpacesWithCapacity(root, 64)

  private def renderNoSpacesWithCapacity(root: Json, initialCapacity: Int): String = {
    val sb = new java.lang.StringBuilder(math.max(16, initialCapacity))
    val stack = new mutable.ArrayDeque[RenderStep](8)

    val folder: Json.Folder[Unit] = new Json.Folder[Unit] {
      def onNull: Unit = {
        val _ = sb.append("null")
      }

      def onBoolean(value: Boolean): Unit = {
        val _ = sb.append(if value then "true" else "false")
      }

      def onNumber(value: JsonNumber): Unit = {
        val _ = sb.append(value.toString)
      }

      def onString(value: String): Unit =
        appendJsonString(sb, value)

      def onArray(values: Vector[Json]): Unit =
        if values.isEmpty then {
          val _ = sb.append("[]")
        } else {
          val _ = sb.append('[')
          val iter = values.iterator
          val first = iter.next()
          val _ = stack.append(if iter.hasNext then RenderStep.ArrayNext(iter) else RenderStep.CloseArray)
          if first.isArray || first.isObject then {
            val _ = stack.append(RenderStep.Emit(first))
          } else first.foldWith(this)
        }

      def onObject(obj: JsonObject): Unit = {
        val entries = obj.toIterable.iterator
        if !entries.hasNext then {
          val _ = sb.append("{}")
        } else {
          val first = entries.next()
          val _ = sb.append('{')
          appendJsonString(sb, first._1)
          val _ = sb.append(':')
          val _ =
            stack.append(if entries.hasNext then RenderStep.ObjectNext(entries) else RenderStep.CloseObject)
          if first._2.isArray || first._2.isObject then {
            val _ = stack.append(RenderStep.Emit(first._2))
          } else first._2.foldWith(this)
        }
      }
    }

    @tailrec
    def loop(): Unit =
      if stack.isEmpty then ()
      else {
        stack.last match {
          case RenderStep.Emit(json) =>
            val _ = stack.removeLast()
            json.foldWith(folder)
          case RenderStep.ArrayNext(iter) =>
            if iter.hasNext then {
              val _ = sb.append(',')
              iter.next().foldWith(folder)
            } else {
              val _ = stack.removeLast()
              val _ = sb.append(']')
            }
          case RenderStep.ObjectNext(iter) =>
            if iter.hasNext then {
              val entry = iter.next()
              val _ = sb.append(',')
              appendJsonString(sb, entry._1)
              val _ = sb.append(':')
              entry._2.foldWith(folder)
            } else {
              val _ = stack.removeLast()
              val _ = sb.append('}')
            }
          case RenderStep.CloseArray =>
            val _ = stack.removeLast()
            val _ = sb.append(']')
          case RenderStep.CloseObject =>
            val _ = stack.removeLast()
            val _ = sb.append('}')
        }
        loop()
      }

    root.foldWith(folder)
    loop()
    sb.toString
  }

  private def appendJsonString(sb: java.lang.StringBuilder, value: String): Unit = {
    val _ = sb.append('"')
    val len = value.length

    @tailrec
    def loop(index: Int, chunkStart: Int): Unit =
      if index >= len then {
        if chunkStart < len then {
          val _ = sb.append(value, chunkStart, len)
        }
        val _ = sb.append('"')
      } else {
        val ch = value.charAt(index)
        val escaped: Char = ch match {
          case '"' => '"'
          case '\\' => '\\'
          case '\b' => 'b'
          case '\f' => 'f'
          case '\n' => 'n'
          case '\r' => 'r'
          case '\t' => 't'
          case c if Character.isISOControl(c) => '\u0001'
          case _ => '\u0000'
        }
        if escaped == '\u0000' then loop(index + 1, chunkStart)
        else {
          if chunkStart < index then {
            val _ = sb.append(value, chunkStart, index)
          }
          val _ = sb.append('\\')
          if escaped == '\u0001' then {
            val code = ch.toInt
            val _ = sb
              .append('u')
              .append(HexDigits.charAt((code >>> 12) & 0xf))
              .append(HexDigits.charAt((code >>> 8) & 0xf))
              .append(HexDigits.charAt((code >>> 4) & 0xf))
              .append(HexDigits.charAt(code & 0xf))
          } else {
            val _ = sb.append(escaped)
          }
          loop(index + 1, index + 1)
        }
      }

    loop(0, 0)
  }

  @tailrec
  private def maskHeaderApplicable(
      applicable: List[MaskingRule],
      name: String,
      value: String
  ): Option[String] =
    applicable match {
      case Nil => Some(value)
      case rule :: tail =>
        if !(isWholeValueRule(rule) || fieldMatches(rule, name)) then maskHeaderApplicable(tail, name, value)
        // `Remove` on a header drops the header entirely, matching what it does to an object key.
        else if rule.kind == MaskingKind.Remove then None
        else maskHeaderApplicable(tail, name, maskString(rule.kind, value))
    }

  private def maskHeadersApplicable(
      applicable: List[MaskingRule],
      headers: Map[String, String]
  ): Map[String, String] =
    if applicable.isEmpty || headers.isEmpty then headers
    else
      headers.flatMap { (name, value) =>
        maskHeaderApplicable(applicable, name, value).map(name -> _)
      }

  // -------------------------------------------------------------------------------------------
  // scope
  // -------------------------------------------------------------------------------------------

  /** Matches `regex` against `input`, failing closed (`true`, toward masking) if the JVM regex engine
    * exhausts its call stack on a long input against a recursive alternation pattern.
    */
  private def matchesFailClosed(regex: Regex, input: String): Boolean =
    try regex.matches(input)
    catch {
      case _: StackOverflowError => true
    }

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
    if !json.isArray && !json.isObject then Eval.now(json)
    else
      json.arrayOrObject(
        or = Eval.now(json),
        jsonArray = values => walkArray(rule, values, json),
        jsonObject = obj => walkObject(rule, obj, json)
      )

  private def walkArray(rule: MaskingRule, values: Vector[Json], original: Json): Eval[Json] = {
    val len = values.length

    def step(index: Int, changed: Boolean, reversed: List[Json]): Eval[Json] = {
      @tailrec
      def loop(i: Int, ch: Boolean, rev: List[Json]): Eval[Json] =
        if i >= len then Eval.now(if ch then Json.fromValues(rev.reverse) else original)
        else {
          val current = values(i)
          if !current.isArray && !current.isObject then loop(i + 1, ch, if ch then current :: rev else rev)
          else
            Eval.defer(walk(rule, current)).flatMap { walked =>
              if walked eq current then step(i + 1, ch, if ch then current :: rev else rev)
              else {
                val base = if ch then rev else prependPrefix(values, 0, i, Nil)
                step(i + 1, changed = true, walked :: base)
              }
            }
        }

      loop(index, changed, reversed)
    }

    step(0, changed = false, Nil)
  }

  private def walkObject(rule: MaskingRule, obj: JsonObject, original: Json): Eval[Json] = {
    val iter = obj.toIterable.iterator

    def step(index: Int, changed: Boolean, reversed: List[(String, Json)]): Eval[Json] = {
      @tailrec
      def loop(i: Int, ch: Boolean, rev: List[(String, Json)]): Eval[Json] =
        if !iter.hasNext then
          Eval.now(
            if ch then Json.fromJsonObject(JsonObject.fromIterable(rev.reverse))
            else original
          )
        else {
          val entry = iter.next()
          val name = entry._1
          val value = entry._2
          if fieldMatches(rule, name) then
            rule.kind match {
              case MaskingKind.Remove =>
                val base = if ch then rev else prependPrefixFromObject(obj, i)
                loop(i + 1, ch = true, base)

              case MaskingKind.Replace(replacement) =>
                val base = if ch then rev else prependPrefixFromObject(obj, i)
                loop(i + 1, ch = true, (name -> Json.fromString(replacement)) :: base)

              case mask @ MaskingKind.Mask(_, _) =>
                if value.isNull then loop(i + 1, ch, if ch then entry :: rev else rev)
                else if !value.isArray && !value.isObject then {
                  val masked = maskPrimitiveJson(mask, value)
                  val base = if ch then rev else prependPrefixFromObject(obj, i)
                  loop(i + 1, ch = true, (name -> masked) :: base)
                } else
                  Eval.defer(maskJsonValue(mask, value)).flatMap { masked =>
                    if masked eq value then step(i + 1, ch, if ch then entry :: rev else rev)
                    else {
                      val base = if ch then rev else prependPrefixFromObject(obj, i)
                      step(i + 1, changed = true, (name -> masked) :: base)
                    }
                  }
            }
          else if !value.isArray && !value.isObject then loop(i + 1, ch, if ch then entry :: rev else rev)
          else
            Eval.defer(walk(rule, value)).flatMap { walked =>
              if walked eq value then step(i + 1, ch, if ch then entry :: rev else rev)
              else {
                val base = if ch then rev else prependPrefixFromObject(obj, i)
                step(i + 1, changed = true, (name -> walked) :: base)
              }
            }
        }

      loop(index, changed, reversed)
    }

    step(0, changed = false, Nil)
  }

  @tailrec
  private def prependPrefix[A](items: Vector[A], index: Int, end: Int, acc: List[A]): List[A] =
    if index >= end then acc
    else prependPrefix(items, index + 1, end, items(index) :: acc)

  private def prependPrefixFromObject(obj: JsonObject, count: Int): List[(String, Json)] = {
    val prefixIter = obj.toIterable.iterator

    @tailrec
    def copy(remaining: Int, acc: List[(String, Json)]): List[(String, Json)] =
      if remaining <= 0 || !prefixIter.hasNext then acc
      else copy(remaining - 1, prefixIter.next() :: acc)

    copy(count, Nil)
  }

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
    if value.isNull then Eval.now(value)
    else if !value.isArray && !value.isObject then Eval.now(maskPrimitiveJson(mask, value))
    else
      value.arrayOrObject(
        or = Eval.now(value),
        jsonArray = values => traverseEval(values)(v => maskJsonValue(mask, v)).map(Json.fromValues),
        jsonObject = obj =>
          traverseEvalIter(obj.toIterable.iterator)(entry => maskJsonValue(mask, entry._2).map(entry._1 -> _))
            .map(entries => Json.fromJsonObject(JsonObject.fromIterable(entries)))
      )

  private def maskPrimitiveJson(mask: MaskingKind.Mask, value: Json): Json =
    value.fold(
      jsonNull = value,
      jsonBoolean = flag => Json.fromString(maskKeepingEnds(flag.toString, mask)),
      jsonNumber = number => Json.fromString(maskKeepingEnds(number.toString, mask)),
      jsonString = text => Json.fromString(maskKeepingEnds(text, mask)),
      jsonArray = _ => value,
      jsonObject = _ => value
    )

  private def traverseEval[A, B](items: Vector[A])(f: A => Eval[B]): Eval[List[B]] = {
    val len = items.length
    def loop(index: Int, reversed: List[B]): Eval[List[B]] =
      if index >= len then Eval.now(reversed.reverse)
      else Eval.defer(f(items(index))).flatMap(mapped => loop(index + 1, mapped :: reversed))
    loop(0, Nil)
  }

  private def traverseEvalIter[A, B](iter: Iterator[A])(f: A => Eval[B]): Eval[List[B]] = {
    def loop(reversed: List[B]): Eval[List[B]] =
      if !iter.hasNext then Eval.now(reversed.reverse)
      else Eval.defer(f(iter.next())).flatMap(mapped => loop(mapped :: reversed))
    loop(Nil)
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
