package kui.filter

import java.util.{ArrayList, Collections, HashMap}

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*

import dev.cel.common.CelAbstractSyntaxTree
import dev.cel.common.ast.CelExpr
import dev.cel.common.navigation.CelNavigableAst
import dev.cel.common.types.{MapType, SimpleType}
import dev.cel.compiler.{CelCompiler, CelCompilerFactory}
import dev.cel.parser.CelStandardMacro
import dev.cel.runtime.{CelRuntime, CelRuntimeFactory}
import io.circe.{parser, Json, JsonNumber, JsonObject}

/** The variables a smart filter can talk about, and how one record becomes them.
  *
  * The list is **Kafbat's, unchanged** (ADR-017). A user migrating from Kafbat has filters written down — in
  * a runbook, in a chat message, in their head — and a KUI that renamed `keyAsText` to `keyText` would make
  * every one of them a compile error for no benefit. `CelEnvironmentSuite` asserts the list in both
  * directions: a variable documented but not declared, or declared but not documented, fails the build.
  *
  * ## The variables
  *
  * | Name                 | Type                | What it is                                                |
  * |:---------------------|:--------------------|:----------------------------------------------------------|
  * | `record.partition`   | int                 | the partition the record was read from                    |
  * | `record.offset`      | int                 | its offset within that partition                          |
  * | `record.timestampMs` | int                 | its timestamp, in milliseconds since the epoch            |
  * | `record.keyAsText`   | string              | the key, decoded by the key serde                         |
  * | `record.valueAsText` | string              | the value, decoded by the value serde                     |
  * | `record.headers`     | map(string, string) | header names to their rendered values                     |
  * | `record.key`         | dyn                 | the key parsed as JSON — **absent** when it is not JSON   |
  * | `record.value`       | dyn                 | the value parsed as JSON — **absent** when it is not JSON |
  *
  * `key` and `value` are absent rather than null when the payload is not JSON, and that is a decision worth
  * defending. A filter reading `record.value.status` against a topic of plain text gets a runtime error,
  * which is counted and shown; if the field were null, the same filter would silently match nothing, and the
  * user would conclude their data was wrong rather than their filter.
  *
  * ## The limits
  *
  * | Limit                  | Default                     | Why                                                                                                     |
  * |:-----------------------|:----------------------------|:--------------------------------------------------------------------------------------------------------|
  * | source length          | 8 KiB                       | a CEL predicate longer than that is a program, not a filter                                             |
  * | AST nodes              | 1 000                       | the cheap half of ADR-017's complexity limit, checked after parsing and before caching                  |
  * | per-record deadline    | 10 ms                       | at 20 000 records a page it bounds the worst case to 200 s, which the browse deadline then cuts to 60 s |
  * | JSON value text        | 1 048 576 UTF-16 chars      | refuses oversized decoded payloads before the JSON parser allocates their trees                         |
  * | JSON value nodes       | 50 000                      | bounds conversion of parsed `record.key`/`record.value`, since the deadline above cannot (see below)    |
  * | compiled-program cache | 10 000 entries, 1 hour      | ADR-017                                                                                                 |
  * | regex engine           | re2j, through CEL's default | linear time, so a regex filter cannot backtrack the service to a halt                                   |
  *
  * All six are `kui.message.filter.*` configuration keys with these defaults.
  *
  * The per-record deadline is enforced by `Sync[F].interruptible` around the whole evaluation, JSON parsing
  * included (`CelFilterEngine`'s `program.test`). `interruptible` only requests `Thread.interrupt()`; it
  * cannot stop code that never checks for it, and neither `io.circe`'s parser nor [[toJava]]'s walk of the
  * parsed tree does. A producer controls the bytes of `record.value`, so without a budget of its own, one
  * pathological record — a very large or very deeply nested JSON value — spends CPU on its thread for as long
  * as the walk takes regardless of the ten-millisecond deadline, and a burst of such records from concurrent
  * browses can occupy the whole interruptible pool while every deadline it reports is a fiction. The JSON
  * text limit bounds what reaches the parser, and the node limit bounds the conversion walk, independently of
  * whether the interrupt is honored; [[toJava]] also caps recursion depth, since a narrow, very deep
  * structure can exhaust the JVM stack long before it exhausts the node budget.
  */
object CelEnvironment {

  /** Every field of `record`, in the order the help modal lists them. */
  val Variables: List[String] = List(
    "partition",
    "offset",
    "timestampMs",
    "keyAsText",
    "valueAsText",
    "headers",
    "key",
    "value"
  )

  /** The one top-level variable. Everything else hangs off it, which is what makes a filter read like a
    * sentence about a record rather than like a function call.
    */
  val RecordVariable: String = "record"

  /** `record` is a `map(string, dyn)` rather than a declared message type.
    *
    * A message type would give better compile-time checking and would require a protobuf descriptor for a
    * shape that is half dynamic anyway: `record.value` is whatever JSON the user's producer writes, and no
    * descriptor can describe that. The trade is deliberate — `record.nosuchfield` is a runtime error rather
    * than a compile error, and a runtime error on a filter is already a first-class, counted, non-fatal
    * outcome.
    */
  private val RecordType = MapType.create(SimpleType.STRING, SimpleType.DYN)

  /** Maximum iterations a CEL comprehension (`all`, `exists`, `map`, `filter`) may execute in a single
    * evaluation before failing fast, bounding CPU time even when `Thread.interrupt()` is not checked by
    * `dev.cel`'s interpreter.
    */
  val DefaultMaxComprehensionIterations: Int = 10000

  /** Maximum compiled RE2J regex program size permitted in a CEL `matches` call, preventing pathological
    * repetition patterns from exhausting CPU or memory.
    */
  val DefaultMaxRegexProgramSize: Int = 1024

  /** A compiler with the standard macros (`has`, `all`, `exists`, `map`, `filter`) and one variable.
    *
    * The standard macros are the ones the help modal shows examples of, so leaving them out would make the
    * documented examples fail to compile.
    */
  private val options: dev.cel.common.CelOptions =
    dev.cel.common.CelOptions
      .current()
      .enableHeterogeneousNumericComparisons(true)
      .comprehensionMaxIterations(DefaultMaxComprehensionIterations)
      .maxRegexProgramSize(DefaultMaxRegexProgramSize)
      .build()

  /** Lazily initialized stateless flyweights shared across all clusters in the JVM. Both `CelCompiler` and
    * `CelRuntime` are immutable and thread-safe once built.
    */
  private lazy val sharedCompiler: CelCompiler =
    CelCompilerFactory
      .standardCelCompilerBuilder()
      .setOptions(options)
      .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
      .addVar(RecordVariable, RecordType)
      .build()

  private lazy val sharedRuntime: CelRuntime =
    CelRuntimeFactory.standardCelRuntimeBuilder().setOptions(options).build()

  def compiler: CelCompiler = sharedCompiler

  def runtime: CelRuntime = sharedRuntime

  /** The activation a program is evaluated against: one entry, `record`, holding [[recordFields]].
    *
    * Separate from `recordFields` because the program's variable is `record` and its *contents* are what
    * every test and every piece of documentation talks about. Collapsing the two is exactly the mistake that
    * makes CEL return an unknown set instead of a boolean, which surfaces as "the filter returned something
    * that is not true or false" and reads like a user error rather than a wiring one.
    */
  def activation(
      record: FilterableRecord,
      maxJsonNodes: Int = DefaultMaxJsonNodes,
      maxJsonChars: Int = DefaultMaxJsonChars,
      neededDynamicFields: Set[String] = AllDynamicFields
  ): java.util.Map[String, Object] =
    java.util.Collections.singletonMap(
      RecordVariable,
      recordFields(record, maxJsonNodes, maxJsonChars, neededDynamicFields)
    )

  /** One record, as the fields of `record`.
    *
    * Every number is a `java.lang.Long` because CEL's `int` is 64-bit and handing it an `Integer` makes
    * `record.partition == 0` fail to find an overload — a comparison that looks obviously correct and is
    * rejected at run time, which is the worst kind of failure to debug from a filter box.
    *
    * `neededDynamicFields` skips `asDynamic` for `key`/`value` when the caller already knows the compiled
    * filter never reads them (`record.partition == 0` being the obvious one): parsing and converting a
    * record's decoded text to JSON for a filter that cannot possibly look at it is pure cost, and — since
    * that text is producer-controlled — pure attack surface too. Defaulting to [[AllDynamicFields]] keeps
    * every direct caller (tests, the warm-up call) exactly as correct as before this parameter existed.
    */
  def recordFields(
      record: FilterableRecord,
      maxJsonNodes: Int = DefaultMaxJsonNodes,
      maxJsonChars: Int = DefaultMaxJsonChars,
      neededDynamicFields: Set[String] = AllDynamicFields
  ): java.util.Map[String, Object] = {
    val fields = new HashMap[String, Object](12)
    val _ = fields.put("partition", java.lang.Long.valueOf(record.partition.toLong))
    val _ = fields.put("offset", java.lang.Long.valueOf(record.offset))
    val _ = fields.put("timestampMs", java.lang.Long.valueOf(record.timestampMs))
    val _ = fields.put("keyAsText", record.keyAsText)
    val _ = fields.put("valueAsText", record.valueAsText)
    val _ = fields.put(
      "headers",
      if record.headers.isEmpty then Collections.emptyMap[String, String]() else record.headers.asJava
    )
    if neededDynamicFields.contains("key") then
      asDynamic(record.keyAsText, maxJsonNodes, maxJsonChars).foreach { value =>
        val _ = fields.put("key", value)
      }
    if neededDynamicFields.contains("value") then
      asDynamic(record.valueAsText, maxJsonNodes, maxJsonChars).foreach { value =>
        val _ = fields.put("value", value)
      }
    Collections.unmodifiableMap(fields)
  }

  /** `{"key", "value"}` — the subset of `record`'s fields that are ever worth skipping, since every other
    * field is cheap to compute unconditionally.
    */
  val AllDynamicFields: Set[String] = Set("key", "value")

  /** Which of [[AllDynamicFields]] a compiled filter can actually observe, computed once per compiled program
    * rather than once per record.
    *
    * Deliberately over-inclusive rather than exact: it flags a field as needed on any `record.key`/
    * `record.value` **select** (including the one `has()` expands to, and one nested arbitrarily deep, e.g.
    * `record.value.items[0]`) and on any `record["key"]`/`record["value"]` **index** call, without checking
    * that the select's or index's operand chain actually resolves back to the top-level `record` variable. A
    * false positive costs a conversion nobody reads, which [[recordFields]] already paid on every record
    * before this method existed; a false negative would silently make a field a live filter asked for
    * disappear, which is a far worse failure to ship than the perf win is worth. Uses `CelNavigableAst`, the
    * same navigation `CelFilterEngine.compile` already uses to count AST nodes.
    */
  private[filter] def referencedDynamicFields(ast: CelAbstractSyntaxTree): Set[String] = {
    val nodes = CelNavigableAst
      .fromAst(ast)
      .getRoot
      .allNodes()
      .iterator()
      .asScala
      .map(_.expr())
      .toList

    // Only a direct select or a constant-key index proves that the whole map is not observed.
    // Any other use (membership, size, computed keys, aliases in lists/macros) needs all fields.
    val projected = nodes.flatMap { expr =>
      expr.getKind match {
        case CelExpr.ExprKind.Kind.SELECT => Some(expr.select().operand().id())
        case CelExpr.ExprKind.Kind.CALL =>
          val call = expr.call()
          val args = call.args().asScala.toList
          if (call.function() == "_[_]" || call.function() == "_[?_]") && args.sizeIs == 2 &&
            args(1).getKind == CelExpr.ExprKind.Kind.CONSTANT &&
            args(1).constant().getKind == dev.cel.common.ast.CelConstant.Kind.STRING_VALUE
          then Some(args.head.id())
          else None
        case _ => None
      }
    }.toSet
    val observesWholeRecord = nodes.exists(expr =>
      expr.getKind == CelExpr.ExprKind.Kind.IDENT && expr.ident().name() == RecordVariable &&
        !projected.contains(expr.id())
    )
    val fieldSelects = nodes.flatMap { node =>
      node.getKind match {
        case CelExpr.ExprKind.Kind.SELECT =>
          Some(node.select().field())
        case CelExpr.ExprKind.Kind.CALL =>
          val call = node.call()
          if call.function() == "_[_]" || call.function() == "_[?_]" then
            call.args().asScala.collectFirst {
              case arg
                  if arg.getKind == CelExpr.ExprKind.Kind.CONSTANT &&
                    arg.constant().getKind == dev.cel.common.ast.CelConstant.Kind.STRING_VALUE =>
                arg.constant().stringValue()
            }
          else None
        case _ => None
      }
    }.toSet

    if observesWholeRecord then AllDynamicFields else fieldSelects.intersect(AllDynamicFields)
  }

  /** The default of the `JSON value nodes` limit above, used wherever a caller does not have a
    * [[kui.filter.FilterLimits]] to hand (tests, and the engine's warm-up call).
    */
  val DefaultMaxJsonNodes: Int = 50000

  /** Producer-controlled decoded JSON larger than this is refused before it reaches the parser. */
  val DefaultMaxJsonChars: Int = 1024 * 1024

  /** Recursion beyond this depth is refused regardless of how much of the node budget remains, because a
    * narrow structure nested this deep — `[[[[...]]]]` — costs almost nothing in node count but one JVM stack
    * frame per level, and a producer can make the text of such a payload arbitrarily small.
    */
  private val MaxJsonDepth: Int = 500

  /** JSON text as the Java values CEL understands, or `None` when the text is not JSON, or when converting it
    * would exceed `maxNodes` nodes or [[MaxJsonDepth]] levels of nesting.
    *
    * Only objects and arrays count, matching the `Json` serde's rule: a payload of `123` is a number, and
    * exposing it as `record.value` would let `record.value.status` fail in a way that reads like a missing
    * field rather than like a payload that has no fields at all. A payload that blows the budget gets the
    * same treatment on purpose (see the class doc's `## The limits` section): the alternative is a filter
    * referencing `record.value` succeeding on every record but the rare oversized one, which is a much harder
    * failure to notice than a runtime error that is counted and shown.
    */
  private[filter] def asDynamic(
      text: String,
      maxNodes: Int = DefaultMaxJsonNodes,
      maxChars: Int = DefaultMaxJsonChars
  ): Option[Object] =
    if text.length > maxChars || maxNodes <= 0 || !withinContainerBudget(text, maxNodes, MaxJsonDepth) then
      None
    else
      parser.parse(text) match {
        case Right(json) if json.isObject || json.isArray =>
          toJava(json, maxNodes)
        case _ => None
      }

  /** Pure, zero-allocation pre-parse structural guard for [[asDynamic]].
    *
    * Rejects non-container payloads (empty text, plain text, JSON scalars) and payloads whose container
    * nesting depth (`> maxDepth`), container count (`{` + `[` `> maxNodes`), or comma count (`>= maxNodes`)
    * already prove they cannot fit within the conversion budget — avoiding Jawn parsing and Circe AST
    * materialization on rejected inputs while [[JavaConverter]] continues enforcing exact limits.
    */
  private[filter] def withinContainerBudget(
      text: String,
      maxNodes: Int,
      maxDepth: Int = MaxJsonDepth
  ): Boolean =
    if maxNodes <= 0 || maxDepth <= 0 then false
    else {
      val len = text.length

      @tailrec
      def skipLeading(index: Int): Int =
        if index < len && isJsonWhitespace(text.charAt(index)) then skipLeading(index + 1)
        else index

      @tailrec
      def skipTrailing(index: Int): Int =
        if index >= 0 && isJsonWhitespace(text.charAt(index)) then skipTrailing(index - 1)
        else index

      val start = skipLeading(0)
      val end = skipTrailing(len - 1)
      if start >= end then false
      else {
        val open = text.charAt(start)
        val close = text.charAt(end)
        if !((open == '{' && close == '}') || (open == '[' && close == ']')) then false
        else {
          @tailrec
          def scan(
              index: Int,
              depth: Int,
              containers: Int,
              commas: Int,
              inString: Boolean,
              escaped: Boolean
          ): Boolean =
            if index > end then depth == 0 && !inString
            else {
              val c = text.charAt(index)
              if inString then
                if escaped then scan(index + 1, depth, containers, commas, inString = true, escaped = false)
                else if c == '\\' then
                  scan(index + 1, depth, containers, commas, inString = true, escaped = true)
                else if c == '"' then
                  scan(index + 1, depth, containers, commas, inString = false, escaped = false)
                else scan(index + 1, depth, containers, commas, inString = true, escaped = false)
              else if c == '"' then
                scan(index + 1, depth, containers, commas, inString = true, escaped = false)
              else if c == '{' || c == '[' then {
                val nextDepth = depth + 1
                val nextContainers = containers + 1
                if nextDepth > maxDepth || nextContainers > maxNodes then false
                else scan(index + 1, nextDepth, nextContainers, commas, inString = false, escaped = false)
              } else if c == '}' || c == ']' then {
                val nextDepth = depth - 1
                if nextDepth < 0 || (nextDepth == 0 && index < end) then false
                else scan(index + 1, nextDepth, containers, commas, inString = false, escaped = false)
              } else if c == ',' then {
                val nextCommas = commas + 1
                if nextCommas >= maxNodes then false
                else scan(index + 1, depth, containers, nextCommas, inString = false, escaped = false)
              } else scan(index + 1, depth, containers, commas, inString = false, escaped = false)
            }

          scan(start, depth = 0, containers = 0, commas = 0, inString = false, escaped = false)
        }
      }
    }

  private def isJsonWhitespace(c: Char): Boolean =
    c == ' ' || c == '\t' || c == '\n' || c == '\r'

  private def toJava(json: Json, maxNodes: Int): Option[Object] =
    new JavaConverter(maxNodes).convert(json)

  // CEL's own representation of null. A Scala `null` would work by accident and would also be the one
  // value in this file that `-Wunused`'s stricter sibling, the pure-module scalafix rule set, forbids.
  private val SomeNullValue: Option[Object] = Some(com.google.protobuf.NullValue.NULL_VALUE)
  private val SomeTrue: Option[Object] = Some(java.lang.Boolean.TRUE)
  private val SomeFalse: Option[Object] = Some(java.lang.Boolean.FALSE)
  private val SomeEmptyList: Option[Object] = Some(Collections.emptyList[Object]())
  private val SomeEmptyMap: Option[Object] = Some(Collections.emptyMap[String, Object]())

  /** Call-local Circe `Json.Folder` that converts a JSON tree into unmodifiable Java values CEL understands,
    * tracking remaining node budget and recursion depth in a two-element unboxed `Array[Int]` without
    * per-node closure allocations and short-circuiting immediately when either limit is exceeded.
    */
  final private class JavaConverter(maxNodes: Int) extends Json.Folder[Option[Object]] {
    // state(0) = remaining node budget, state(1) = current recursion depth (root = 1)
    private val state: Array[Int] = Array(maxNodes, 1)

    def convert(json: Json): Option[Object] = {
      val left = state(0)
      if left <= 0 || state(1) > MaxJsonDepth then None
      else {
        state(0) = left - 1
        json.foldWith(this)
      }
    }

    def onNull: Option[Object] = SomeNullValue

    def onBoolean(value: Boolean): Option[Object] =
      if value then SomeTrue else SomeFalse

    // CEL has `int`, `uint` and `double` and no arbitrary-precision number. A JSON number that is a
    // whole number becomes an `int` so that `record.value.count == 3` works the way anyone would expect;
    // everything else becomes a `double`.
    def onNumber(number: JsonNumber): Option[Object] =
      Some(
        number.toLong
          .fold[Object](java.lang.Double.valueOf(number.toDouble))(java.lang.Long.valueOf)
      )

    def onString(value: String): Option[Object] = Some(value)

    def onArray(values: Vector[Json]): Option[Object] = {
      val size = values.size
      if size == 0 then SomeEmptyList
      else if size > state(0) || state(1) >= MaxJsonDepth then None
      else {
        val list = new ArrayList[Object](size)
        val iter = values.iterator
        val prevDepth = state(1)
        state(1) = prevDepth + 1

        @tailrec
        def loop(): Option[Object] =
          if !iter.hasNext then Some(Collections.unmodifiableList(list))
          else
            convert(iter.next()) match {
              case Some(item) =>
                val _ = list.add(item)
                loop()
              case None => None
            }

        val result = loop()
        state(1) = prevDepth
        result
      }
    }

    def onObject(obj: JsonObject): Option[Object] = {
      val size = obj.size
      if size == 0 then SomeEmptyMap
      else if size > state(0) || state(1) >= MaxJsonDepth then None
      else {
        val capacity = Math.min(Int.MaxValue.toLong, (size.toLong * 4L) / 3L + 1L).toInt
        val map = new HashMap[String, Object](capacity)
        val iter = obj.toIterable.iterator
        val prevDepth = state(1)
        state(1) = prevDepth + 1

        @tailrec
        def loop(): Option[Object] =
          if !iter.hasNext then Some(Collections.unmodifiableMap(map))
          else {
            val entry = iter.next()
            convert(entry._2) match {
              case Some(field) =>
                val _ = map.put(entry._1, field)
                loop()
              case None => None
            }
          }

        val result = loop()
        state(1) = prevDepth
        result
      }
    }
  }
}
