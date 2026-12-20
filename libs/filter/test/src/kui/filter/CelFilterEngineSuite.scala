package kui.filter

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import dev.cel.common.CelAbstractSyntaxTree
import dev.cel.compiler.CelCompiler
import dev.cel.runtime.CelRuntime

import kui.cache.{BoundedCache, CacheMetrics, CacheStats, TypedBoundedCache}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.testkit.KuiIOSuite

/** What a user is allowed to write, what happens when they write something wrong, and the two properties that
  * make a filter safe to run against a million records.
  */
final class CelFilterEngineSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod-eu")

  private val record: FilterableRecord = FilterableRecord(
    partition = 3,
    offset = 41892L,
    timestampMs = 1_700_000_000_000L,
    keyAsText = "order-1",
    valueAsText = """{"status":"FAILED","total":19.5,"name":{"first":"user1"},"tags":["a","b"]}""",
    headers = Map("trace-id" -> "abc", "kafka_delivery-attempt" -> "3")
  )

  /** The production default deadline is 10 milliseconds, which is the right budget for a filter that runs
    * once per record in a browse. It is the wrong budget for a test: the very first CEL evaluation in a JVM
    * pays for class loading and JIT warm-up, and on a machine running the whole build in parallel that alone
    * can exceed ten milliseconds — so the tests about what a filter *means* would intermittently observe
    * `Left(Timeout)` instead of the answer they assert. The tests that are about the deadline itself pass
    * their own `FilterLimits`, so widening the default here does not weaken them.
    */
  private val generous: FilterLimits = FilterLimits.default.copy(evaluationDeadline = 30.seconds)

  private def engine(
      limits: FilterLimits = generous
  ): Resource[IO, MessageFilterPort[IO]] =
    CelFilterEngine.resource[IO](cluster, limits, FilterMetrics.noop[IO], CacheMetrics.noop[IO])

  /** A `KuiError` is a value, not a `Throwable`, so a suite that wants the happy path has to say so. */
  private def orFail[A](fa: IO[Either[KuiError, A]]): IO[A] =
    fa.flatMap(_.fold(error => IO.raiseError(new AssertionError(error.message)), IO.pure))

  private def evaluate(source: String, against: FilterableRecord = record): IO[Either[FilterError, Boolean]] =
    engine().use { port =>
      for {
        id <- orFail(port.register(source))
        predicate <- orFail(port.predicate(id, Some(source)))
        result <- predicate.test(against)
      } yield result
    }

  /** Every call the engine makes on its metrics, in order, as `(instrument, attribute)`.
    *
    * `FilterMetrics`' own scaladoc says the error count is *asserted* to be the number the stream reports.
    * Until this fake existed nothing asserted it: the only counting fake answered `errored` with `IO.unit`,
    * so deleting the engine's `flatTap` that counts runtime errors and timeouts left `libs.filter.test`
    * green.
    */
  final private case class Counting(metrics: FilterMetrics[IO], calls: Ref[IO, List[(String, String)]])

  private val counting: IO[Counting] =
    Ref.of[IO, List[(String, String)]](Nil).map { calls =>
      Counting(
        new FilterMetrics[IO] {
          def compiled(outcome: String): IO[Unit] = calls.update(_ :+ ("compiled" -> outcome))
          def errored(kind: String): IO[Unit] = calls.update(_ :+ ("errored" -> kind))
        },
        calls
      )
    }

  private def countedEngine(
      metrics: FilterMetrics[IO],
      limits: FilterLimits = generous
  ): Resource[IO, MessageFilterPort[IO]] =
    CelFilterEngine.resource[IO](cluster, limits, metrics, CacheMetrics.noop[IO])

  // ------------------------------------------------------------------ the environment

  test("the environment exposes exactly the documented variables, in both directions") {
    // A variable in the help that does not exist would be a documented feature that fails to compile the
    // first time a user pastes it. A variable that exists and is not documented is a feature nobody can
    // find. Both are failures, so both fail the build.
    // A record whose key and value are both JSON, so that all eight fields are present at once: `key`
    // and `value` are absent by design when the payload is not JSON, which is its own test below.
    val jsonBoth = record.copy(keyAsText = """{"id":1}""")
    val fields = CelEnvironment.recordFields(jsonBoth)
    val declared = scala.jdk.CollectionConverters.SetHasAsScala(fields.keySet()).asScala.toSet
    assertEquals(declared, CelEnvironment.Variables.toSet)
    // And the other direction: nothing is exposed that the help does not list.
    assert(declared.subsetOf(CelEnvironment.Variables.toSet))
  }

  test("every documented variable compiles and evaluates") {
    CelEnvironment.Variables.traverse_ { name =>
      evaluate(s"has(record.$name) || true").map(result => assertEquals(result, Right(true), clue = name))
    }
  }

  test("the metadata fields compare as numbers, not as a type error") {
    // `record.partition == 3` is the first thing anyone writes. If CEL is handed an Integer where it expects
    // its 64-bit `int`, this fails to find an overload at run time — a comparison that looks obviously
    // correct and is rejected, which is a miserable thing to debug from a filter box.
    evaluate("record.partition == 3").assertEquals(Right(true)) >>
      evaluate("record.offset == 41892").assertEquals(Right(true)) >>
      evaluate("record.timestampMs > 1000").assertEquals(Right(true))
  }

  test("JSON values are addressable as dyn, at any depth and through arrays") {
    evaluate("record.value.status == 'FAILED'").assertEquals(Right(true)) >>
      evaluate("record.value.name.first == 'user1'").assertEquals(Right(true)) >>
      evaluate("record.value.tags[0] == 'a'").assertEquals(Right(true)) >>
      evaluate("record.value.total > 19.0").assertEquals(Right(true))
  }

  test("text and headers are addressable too") {
    evaluate("record.keyAsText == 'order-1'").assertEquals(Right(true)) >>
      evaluate("record.valueAsText.contains('FAILED')").assertEquals(Right(true)) >>
      evaluate("record.headers['trace-id'] == 'abc'").assertEquals(Right(true))
  }

  test("a non-JSON value leaves record.value unset while valueAsText stays populated") {
    val plain = record.copy(valueAsText = "not json at all")
    // Unset, not null. A filter reading `record.value.status` against a text topic gets a counted, visible
    // runtime error; with a null it would silently match nothing and the user would blame their data.
    evaluate("record.valueAsText.contains('json')", plain).assertEquals(Right(true)) >>
      evaluate("has(record.value)", plain).assertEquals(Right(false))
  }

  test("a bare JSON number is not exposed as a value either, matching the Json serde's rule") {
    val numeric = record.copy(valueAsText = "123")
    evaluate("has(record.value)", numeric).assertEquals(Right(false))
  }

  test("a JSON value over the node budget is treated as absent, not evaluated regardless") {
    // The producer controls these bytes. A wide object with more entries than the budget allows must not
    // reach the CEL evaluator at all, the same way a non-JSON payload does not — the alternative is a
    // filter on `record.value` that quietly stops erroring only for the record that is trying to hurt it.
    val wide = record.copy(valueAsText = (1 to 20).map(i => s""""f$i":$i""").mkString("{", ",", "}"))
    val tight = generous.copy(maxJsonValueNodes = 5)

    engine(tight).use { port =>
      for {
        id <- orFail(port.register("has(record.value)"))
        predicate <- orFail(port.predicate(id, Some("has(record.value)")))
        result <- predicate.test(wide)
      } yield assertEquals(result, Right(false), "a payload well over the node budget was still parsed")
    } >> // The same payload, under the production default, is nowhere near the budget and still parses.
      evaluate("has(record.value)", wide).assertEquals(Right(true))
  }

  test("a decoded JSON value over the text limit is refused before parsing") {
    val large = record.copy(valueAsText = s"""{"field":"${"x" * 100}"}""")
    val tight = generous.copy(maxJsonValueChars = 32)

    engine(tight).use { port =>
      for {
        id <- orFail(port.register("has(record.value)"))
        predicate <- orFail(port.predicate(id, Some("has(record.value)")))
        result <- predicate.test(large)
      } yield assertEquals(result, Right(false), "an over-limit payload reached the JSON parser")
    } >> evaluate("has(record.value)", large).assertEquals(Right(true))
  }

  test("a JSON value nested deeper than the walk allows is treated as absent, not a stack overflow") {
    // Depth, not width: a producer can make `[[[[...]]]]` arbitrarily deep for very little wire size, which
    // costs the walk one JVM stack frame per level rather than one unit of the node budget above.
    val depth = 5000
    val deeplyNested = record.copy(valueAsText = ("[" * depth) + "1" + ("]" * depth))
    evaluate("has(record.value)", deeplyNested).assertEquals(Right(false))
  }

  test("asDynamic enforces exact node budgets and short-circuits large over-budget arrays and objects") {
    // Exact boundary: array of 3 ints has 1 (array) + 3 (items) = 4 nodes; object of 2 entries has 3 nodes.
    assert(CelEnvironment.asDynamic("[1,2,3]", maxNodes = 4).isDefined)
    assertEquals(CelEnvironment.asDynamic("[1,2,3]", maxNodes = 3), None)
    assert(CelEnvironment.asDynamic("""{"a":1,"b":2}""", maxNodes = 3).isDefined)
    assertEquals(CelEnvironment.asDynamic("""{"a":1,"b":2}""", maxNodes = 2), None)
    assertEquals(CelEnvironment.asDynamic("[]", maxNodes = 0), None)
    assert(CelEnvironment.asDynamic("[]", maxNodes = 1).isDefined)
    assert(CelEnvironment.asDynamic("{}", maxNodes = 1).isDefined)

    // Large arrays and objects far exceeding a tight budget fail fast and return None.
    val hugeArray = (1 to 10000).mkString("[", ",", "]")
    val hugeObject = (1 to 10000).map(i => s""""k$i":$i""").mkString("{", ",", "}")
    val nestedOverBudget = """{"ok":[1,2],"big":[""" + (1 to 10000).mkString(",") + "]}"
    assertEquals(CelEnvironment.asDynamic(hugeArray, maxNodes = 10), None)
    assertEquals(CelEnvironment.asDynamic(hugeObject, maxNodes = 10), None)
    assertEquals(CelEnvironment.asDynamic(nestedOverBudget, maxNodes = 10), None)

    // Verify all JSON primitive and container types preserve exact CEL evaluation semantics.
    val rich = record.copy(
      valueAsText =
        """{"flag":true,"off":false,"none":null,"intVal":42,"dblVal":3.5,"emptyArr":[],"emptyObj":{},"nested":{"arr":[1,"two",null]}}"""
    )
    evaluate(
      "record.value.flag == true && record.value.off == false && record.value.none == null && " +
        "record.value.intVal == 42 && record.value.dblVal == 3.5 && size(record.value.emptyArr) == 0 && " +
        "size(record.value.emptyObj) == 0 && record.value.nested.arr[1] == 'two'",
      rich
    ).assertEquals(Right(true))
  }

  test("withinContainerBudget rejects non-containers and over-budget structures without false rejections") {
    // Non-containers and malformed outer delimiters fail pre-parse without invoking Jawn.
    List(
      "",
      "   \t\r\n  ",
      "plain text",
      "123",
      "true",
      "false",
      "null",
      "\"hello\"",
      "{",
      "}",
      "[",
      "]",
      "{]",
      "[}",
      "{}{}",
      "{} []"
    ).foreach { nonContainer =>
      assertEquals(CelEnvironment.withinContainerBudget(nonContainer, 100), false, clue = nonContainer)
      assertEquals(CelEnvironment.asDynamic(nonContainer, maxNodes = 100), None, clue = nonContainer)
    }

    // RFC 8259 whitespace-padded objects and arrays pass and convert cleanly.
    assert(CelEnvironment.withinContainerBudget(" \t\r\n{\"a\":1}\r\n ", maxNodes = 2))
    assert(CelEnvironment.asDynamic(" \t\r\n{\"a\":1}\r\n ", maxNodes = 2).isDefined)
    assert(CelEnvironment.withinContainerBudget(" \n[1,2]\t ", maxNodes = 3))
    assert(CelEnvironment.asDynamic(" \n[1,2]\t ", maxNodes = 3).isDefined)

    // Structural delimiters and commas inside quoted strings (including escaped quotes and backslashes)
    // must never be counted against container, depth, or comma budgets.
    val trickyStringJson = """{"s":"{[[[,\"\\\",]]]}","t":"\\"}"""
    assert(CelEnvironment.withinContainerBudget(trickyStringJson, maxNodes = 3, maxDepth = 1))
    assert(CelEnvironment.asDynamic(trickyStringJson, maxNodes = 3).isDefined)

    // Depth boundary: 500 empty nested arrays fit inside MaxJsonDepth = 500; 501 exceeds it pre-parse.
    val depth500 = ("[" * 500) + ("]" * 500)
    val depth501 = ("[" * 501) + ("]" * 501)
    assert(CelEnvironment.withinContainerBudget(depth500, maxNodes = 500))
    assert(CelEnvironment.asDynamic(depth500, maxNodes = 500).isDefined)
    assertEquals(CelEnvironment.withinContainerBudget(depth501, maxNodes = 1000), false)
    assertEquals(CelEnvironment.asDynamic(depth501, maxNodes = 1000), None)

    // Container count and comma count lower bounds reject over-budget inputs pre-parse.
    assert(CelEnvironment.withinContainerBudget("[[[]]]", maxNodes = 3))
    assert(CelEnvironment.asDynamic("[[[]]]", maxNodes = 3).isDefined)
    assertEquals(CelEnvironment.withinContainerBudget("[[[[]]]]", maxNodes = 3), false)
    assertEquals(CelEnvironment.asDynamic("[[[[]]]]", maxNodes = 3), None)

    assert(CelEnvironment.withinContainerBudget("[1,2,3]", maxNodes = 3))
    assertEquals(CelEnvironment.asDynamic("[1,2,3]", maxNodes = 3), None)
    assertEquals(CelEnvironment.withinContainerBudget("[1,2,3,4]", maxNodes = 3), false)
    assertEquals(CelEnvironment.asDynamic("[1,2,3,4]", maxNodes = 3), None)

    // Empty headers reuse the shared empty map and evaluate identically in CEL.
    val noHeaders = record.copy(headers = Map.empty)
    val fields = CelEnvironment.recordFields(noHeaders)
    assertEquals(fields.get("headers"), java.util.Collections.emptyMap[String, String]())
    evaluate("size(record.headers) == 0", noHeaders).assertEquals(Right(true))
  }

  test(
    "referencedDynamicFields finds record.key/record.value however a filter spells them, and nothing" +
      " when a filter never mentions either"
  ) {
    // The set this returns decides whether `recordFields` bothers parsing a record's key or value as JSON
    // at all. Under-detecting is the dangerous direction — it would silently make a field a live filter
    // reads disappear — so every shape a filter can use to reach `record.key`/`record.value` is asserted
    // here on its own, not just exercised incidentally by some other test.
    def fieldsOf(source: String): Set[String] =
      CelEnvironment.referencedDynamicFields(CelEnvironment.compiler.compile(source).getAst)

    assertEquals(fieldsOf("record.partition == 0"), Set.empty[String])
    assertEquals(fieldsOf("record.keyAsText == 'x' && record.valueAsText == 'y'"), Set.empty[String])
    assertEquals(fieldsOf("record.key == 'x'"), Set("key"))
    assertEquals(fieldsOf("record.value.status == 'FAILED'"), Set("value"))
    assertEquals(fieldsOf("has(record.value.status)"), Set("value"))
    assertEquals(fieldsOf("record.value.items[0].price > 1.0"), Set("value"))
    assertEquals(fieldsOf("record.value.items.exists(i, i.price > 1.0)"), Set("value"))
    assertEquals(fieldsOf("record[\"value\"].status == 'x'"), Set("value"))
    assertEquals(fieldsOf("record.key == 'a' && record.value.status == 'b'"), Set("key", "value"))
  }

  test("a filter that never mentions record.key/record.value still evaluates correctly end to end") {
    // The optimisation `referencedDynamicFields` enables must not change what any filter answers, only how
    // much work answering it costs. `record` here has a value that would fail to parse as JSON at all, and
    // the filter below still has to see the correct verdict.
    val textOnly = record.copy(valueAsText = "not json at all")
    evaluate("record.partition == 3 && record.keyAsText == 'order-1'", textOnly).assertEquals(Right(true))
  }

  test("pruning preserves membership computed keys and whole-record access") {
    List(
      "'value' in record",
      "record['val' + 'ue'].status == 'FAILED'",
      "size(record) == 7",
      "[record].exists(r, 'value' in r)"
    ).traverse_(source => evaluate(source).assertEquals(Right(true)))
  }

  // ------------------------------------------------------------------ compilation

  test("the three examples from the user-facing help compile") {
    // These are the filters people will paste first, because they are the ones the reference product shows
    // them. If they do not compile here, the feature is not the feature they know.
    val examples = List(
      "record.partition == 0",
      "record.keyAsText.startsWith('order')",
      "has(record.value.status) && record.value.status == 'FAILED'"
    )
    engine().use(port =>
      examples.traverse_(source => port.register(source).map(r => assert(r.isRight, source)))
    )
  }

  test("a compile error carries a position, which is what the editor underlines") {
    engine().use { port =>
      port.register("record.partition ==").map {
        case Right(_) => fail("an incomplete expression must not compile")
        case Left(error) =>
          assertEquals(error.code, ErrorCode.FilterCompile)
          assert(error.details.nonEmpty, "a compile error with no details tells the editor nothing")
          assert(
            error.details.exists(_.restrictions.exists(_.contains("column"))),
            error.details.toString
          )
      }
    }
  }

  test("source over the size limit is rejected before it is parsed") {
    val limits = FilterLimits.default.copy(maxSourceBytes = 64)
    engine(limits).use { port =>
      port.register("true && " * 100 + "true").map { result =>
        assert(result.swap.exists(_.message.contains("limit is 64")), result.toString)
      }
    }
  }

  test("the size limit is exactly the size limit, in both directions") {
    /*
     * Ungated until now: widening the comparison to `bytes > limits.maxSourceBytes * 2` left
     * `./mill libs.filter.test` green, because the case above sends 808 bytes against a limit of 64 — more
     * than twelve times over, so any multiple of the limit short of twelve still refuses it. The boundary
     * itself was asserted in neither direction.
     *
     * Both halves matter, and for different reasons. A limit that is quietly larger than it says is a
     * denial of service the configuration cannot fix: the check exists *before* parsing precisely so that
     * a megabyte of text is refused without being parsed. A limit that is quietly smaller refuses filters
     * an operator has been told are legal.
     */
    val limits = generous.copy(maxSourceBytes = 64)

    // `true && '<padding>' != ''` — a legal CEL boolean whose length is the padding plus sixteen.
    def sourceOf(bytes: Int): String = s"true && '${"x" * (bytes - 16)}' != ''"

    engine(limits).use { port =>
      for {
        exact <- port.register(sourceOf(64))
        over <- port.register(sourceOf(65))
      } yield {
        assertEquals(sourceOf(64).getBytes("UTF-8").length, 64, clue = "the fixture's arithmetic is wrong")
        assert(exact.isRight, s"a source of exactly the limit was refused: $exact")
        assert(
          over.swap.exists(_.message.contains("65 bytes")),
          s"a source one byte over the limit was accepted: $over"
        )
      }
    }
  }

  test("an AST over the node limit is rejected") {
    val limits = FilterLimits.default.copy(maxAstNodes = 5)
    engine(limits).use { port =>
      port.register("record.partition == 0 && record.offset == 1 && record.keyAsText == 'x'").map { result =>
        assert(result.swap.exists(_.message.contains("expression nodes")), result.toString)
      }
    }
  }

  // ------------------------------------------------------------------ evaluation failures

  test("a missing field is a Left, not a thrown exception") {
    evaluate("record.value.nosuchfield == 'x'").map {
      case Left(FilterError.Runtime(_)) => ()
      case other => fail(s"expected a runtime error, got $other")
    }
  }

  test("a non-boolean result is a runtime error, not a truthy value") {
    // `1 + 1` is a perfectly good CEL expression and a nonsensical filter. Calling a non-zero number
    // "matched" is how a user ends up with a filter that appears to work and silently matches everything.
    evaluate("1 + 1").map {
      case Left(FilterError.Runtime(message)) =>
        assert(message.contains("rather than true or false"), message)
      case other => fail(s"expected a runtime error, got $other")
    }
  }

  test("nested comprehensions exceeding the iteration budget fail fast as Runtime errors") {
    assert(CelEnvironment.DefaultMaxComprehensionIterations > 0)
    // 10^5 = 100,000 iterations (> DefaultMaxComprehensionIterations = 10,000) in ~150 bytes.
    val bomb =
      "[1,2,3,4,5,6,7,8,9,10].all(a, [1,2,3,4,5,6,7,8,9,10].all(b, [1,2,3,4,5,6,7,8,9,10].all(c, " +
        "[1,2,3,4,5,6,7,8,9,10].all(d, [1,2,3,4,5,6,7,8,9,10].all(e, true)))))"

    for {
      before <- IO.monotonic
      result <- evaluate(bomb)
      after <- IO.monotonic
      normal <- evaluate("[1,2,3,4,5].exists(x, x == 3)")
    } yield {
      result match {
        case Left(FilterError.Runtime(_)) => ()
        case other => fail(s"expected fast FilterError.Runtime for comprehension bomb, got $other")
      }
      assert(after - before < 5.seconds, s"comprehension bomb took ${after - before}")
      assertEquals(normal, Right(true))
    }
  }

  test("oversized regex programs fail fast as Runtime errors while normal regexes still match") {
    assert(CelEnvironment.DefaultMaxRegexProgramSize > 0)
    // RE2J expands bounded repetitions into linear-size instructions; (a{100}){20} exceeds 1024 instructions.
    val oversized = "record.valueAsText.matches('(a{100}){20}')"

    for {
      before <- IO.monotonic
      result <- evaluate(oversized)
      after <- IO.monotonic
      normal <- evaluate("""record.valueAsText.matches('.*"status":"FAILED".*')""")
    } yield {
      result match {
        case Left(FilterError.Runtime(_)) => ()
        case other => fail(s"expected fast FilterError.Runtime for oversized regex, got $other")
      }
      assert(after - before < 5.seconds, s"oversized regex took ${after - before}")
      assertEquals(normal, Right(true))
    }
  }

  test("a runtime error names its kind, which is the metric attribute and the stream event's field") {
    assertEquals(FilterError.Runtime("x").kind, "runtime")
    assertEquals(FilterError.Timeout(10L).kind, "timeout")
  }

  test("an evaluation that outruns the deadline is a Timeout, not a hang") {
    val deadline = FilterLimits.default.copy(evaluationDeadline = 25.millis)
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val parkedDone = new CountDownLatch(1)
    val interrupted = new AtomicBoolean(false)

    val stallingRuntime = interceptingRuntime { ast =>
      val delegateProgram = CelEnvironment.runtime.createProgram(ast)
      val programHandler = new InvocationHandler {
        def invoke(proxy: Object, method: Method, args: Array[Object]): Object =
          if method.getName == "eval" then {
            entered.countDown()
            try {
              val _ = release.await()
              java.lang.Boolean.TRUE
            } catch {
              case _: InterruptedException =>
                interrupted.set(true)
                Thread.currentThread().interrupt()
                java.lang.Boolean.FALSE
            } finally parkedDone.countDown()
          } else method.invoke(delegateProgram, args*)
      }
      Proxy
        .newProxyInstance(
          classOf[CelRuntime.Program].getClassLoader,
          Array(classOf[CelRuntime.Program]),
          programHandler
        )
        .asInstanceOf[CelRuntime.Program]
    }

    val testProgram = for {
      slowCount <- counting
      slowResult <- BoundedCache
        .makeEither[IO, String, KuiError, CelFilterEngine.PreparedProgram](
          "filter.programs",
          cluster,
          deadline.cacheSize,
          Some(deadline.cacheTtl),
          CacheMetrics.noop[IO]
        )
        .use { cache =>
          val port = CelFilterEngine.fromCache[IO](
            deadline,
            slowCount.metrics,
            cache,
            CelEnvironment.compiler,
            stallingRuntime
          )
          for {
            id <- orFail(port.register("record.partition == 3"))
            predicate <- orFail(port.predicate(id, None))
            result <- predicate.test(record)
          } yield result
        }
      exitedCleanly <- IO.interruptible(parkedDone.await(5L, TimeUnit.SECONDS))
      slowCalls <- slowCount.calls.get
      fastCount <- counting
      fastResult <- countedEngine(fastCount.metrics, generous).use { port =>
        for {
          id <- orFail(port.register("record.partition == 3"))
          predicate <- orFail(port.predicate(id, None))
          result <- predicate.test(record)
        } yield result
      }
      fastCalls <- fastCount.calls.get
    } yield {
      assertEquals(entered.getCount, 0L, "stalling program was never entered")
      assertEquals(slowResult, Left(FilterError.Timeout(25L)))
      assert(exitedCleanly, "interrupted evaluation thread did not exit within 5 seconds")
      assert(interrupted.get(), "timeout must interrupt the parked evaluation thread")
      assertEquals(
        slowCalls,
        List("compiled" -> "success", "errored" -> "timeout"),
        "the timeout counter must match the observed timeout exactly"
      )
      assertEquals(fastResult, Right(true), "a fast evaluation must succeed without timing out")
      assertEquals(fastCalls, List("compiled" -> "success"), "a successful evaluation must not record errors")
    }

    testProgram.guarantee(IO(release.countDown()))
  }

  test("cancelling a browse cancels the evaluation in flight rather than waiting it out") {
    // The rule is one word in `CelFilterEngine.program`: `Sync[F].interruptible`, not `Sync[F].blocking`.
    // The comment beside it argues the case — twenty thousand records queued at ten milliseconds each is
    // more than three minutes of work nobody is waiting for any more — and until this case existed,
    // rewriting that word to `blocking` left all 548 of `libs.filter.test` green (W11-A1, wave 11).
    //
    // The difference is only observable when the evaluation is *in* an interruptible region and the work
    // it is doing answers `Thread.interrupt`. So the record carries a header map whose iteration parks,
    // which puts the stall exactly where a real CEL evaluation spends its time: inside `eval`, inside the
    // region the rule is about. `blocking` is uncancelable, so the cancel would have to wait out the whole
    // stall; `interruptible` interrupts the thread and the cancel completes at once.
    val stall = 20.seconds
    val cancelBudget = 5.seconds
    val started = new java.util.concurrent.CountDownLatch(1)
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val stalling = record.copy(headers = new StallingHeaders(started, stall, interrupted))

    engine().use { port =>
      for {
        id <- orFail(port.register("size(record.headers) > 0"))
        predicate <- orFail(port.predicate(id, None))
        fiber <- predicate.test(stalling).start
        // Not a sleep: the latch is counted down by the stalling map itself, so the cancel below is
        // guaranteed to arrive while the evaluation is running rather than before it starts.
        _ <- IO.interruptible(started.await())
        before <- IO.monotonic
        _ <- fiber.cancel
        after <- IO.monotonic
      } yield {
        val took = after - before
        assert(
          took < cancelBudget,
          s"cancelling took $took while the evaluation had ${stall} left to run, so the evaluation is " +
            "not running in an interruptible region"
        )
        assert(
          interrupted.get(),
          "the evaluation was never interrupted, so cancelling a browse does not reach the CEL program"
        )
      }
    }
  }

  /** A header map whose every read parks until it is interrupted, announcing that it has started.
    *
    * `FilterableRecord.headers` is a `Map[String, String]`, which is a trait, and `CelEnvironment.activation`
    * is built *inside* the interruptible region — so a map that stalls on iteration stalls the CEL evaluation
    * itself and nothing else. That is what makes the case above a statement about the product's region and
    * not about the test's own arrangement.
    */
  final private class StallingHeaders(
      started: java.util.concurrent.CountDownLatch,
      held: FiniteDuration,
      interrupted: java.util.concurrent.atomic.AtomicBoolean
  ) extends Map[String, String] {

    private def stall(): Unit = {
      started.countDown()
      try Thread.sleep(held.toMillis)
      catch {
        case _: InterruptedException =>
          interrupted.set(true)
          Thread.currentThread().interrupt()
      }
    }

    def get(key: String): Option[String] = { stall(); None }
    def iterator: Iterator[(String, String)] = { stall(); Iterator.empty }
    def removed(key: String): Map[String, String] = this
    def updated[V1 >: String](key: String, value: V1): Map[String, V1] = Map(key -> value)
  }

  // ------------------------------------------------------------------ identity and caching

  test("ids are a pure function of the source, so two engines agree") {
    // The property Kafbat's per-process salt broke: an id minted by one replica has to mean the same filter
    // on every other one, or a load balancer silently breaks the feature.
    val source = "record.partition == 0"
    assertEquals(FilterId.of(source).value.length, 16)
    assertEquals(FilterId.of(source), FilterId.of(source))
    assertNotEquals(FilterId.of(source), FilterId.of("record.partition == 1"))
    (
      engine().use(port => orFail(port.register(source))),
      engine().use(port => orFail(port.register(source)))
    ).tupled
      .map((first, second) => assertEquals(first, second))
  }

  test("an id is sixteen lowercase hex characters and reads back") {
    val id = FilterId.of("record.offset > 0")
    assertEquals(FilterId.fromString(id.value), Some(id))
    assertEquals(FilterId.fromString("NOTHEX0000000000"), None)
    assertEquals(FilterId.fromString("abc"), None)
  }

  test("a replica that has never seen an id compiles it from the source it was sent with") {
    val source = "record.partition == 3"
    val id = FilterId.of(source)
    // A fresh engine: nothing in its cache, exactly like a pod that started thirty seconds ago.
    engine()
      .use(port => orFail(port.predicate(id, Some(source))).flatMap(_.test(record)))
      .assertEquals(Right(true))
  }

  test("an unknown id with no source is refused rather than silently matching everything") {
    // Pinned to the exact refusal: `isLeft` alone also accepted a mismatch error, a compile error or an
    // infrastructure failure, none of which tells the browser "send the source with it".
    val id = FilterId.of("never registered")
    engine()
      .use(_.predicate(id, None))
      .map(result =>
        assertEquals(
          result.swap.toOption,
          Some(ApplicationError.NotFound("filter", id.value, ErrorCode.Validation))
        )
      )
  }

  test("a source that does not hash to the id it was sent with is refused") {
    // Compiling it anyway would mean the browser and the server disagree about which filter is running,
    // which is the one outcome worse than refusing.
    engine()
      .use(_.predicate(FilterId.of("record.partition == 0"), Some("record.partition == 1")))
      .map(result => assert(result.swap.exists(_.message.contains("does not match"))))
  }

  test("a mismatched source is refused even when the requested id is already cached") {
    val cachedSource = "record.partition == 3"
    val mismatchedSource = "record.partition == 1"

    engine().use { port =>
      for {
        cachedId <- orFail(port.register(cachedSource))
        result <- port.predicate(cachedId, Some(mismatchedSource))
      } yield assert(
        result.swap.exists(_.message.contains("does not match")),
        s"a warm cache bypassed source/id validation: $result"
      )
    }
  }

  // ------------------------------------------------------------------ the test endpoint

  test("the test endpoint answers about one synthetic record without touching Kafka") {
    engine().use(_.test("record.value.status == 'FAILED'", record)).assertEquals(Right(true))
  }

  test("the test endpoint reports a runtime error rather than swallowing it") {
    // During a browse a runtime error is counted and the record excluded. On the test endpoint the error
    // *is* the answer the user came for — so it is pinned to exactly the sentence a browse of the same
    // record reports, as a validation error with no field details, rather than to "some Left".
    val source = "record.value.nosuchfield == 'x'"
    engine().use { port =>
      for {
        id <- orFail(port.register(source))
        predicate <- orFail(port.predicate(id, None))
        browsed <- predicate.test(record)
        tested <- port.test(source, record)
      } yield browsed match {
        case Left(failure @ FilterError.Runtime(message)) =>
          assert(message.nonEmpty, "a runtime error with no message tells the user nothing")
          assertEquals(tested, Left(ApplicationError.Invalid(failure.describe, Nil)))
          assertEquals(tested.swap.toOption.map(_.code), Some(ErrorCode.Validation))
        case other => fail(s"expected the browse to see a runtime error, got $other")
      }
    }
  }

  test("the test endpoint reports a compile error with its code") {
    engine().use(_.test("record.partition ==", record)).map { result =>
      assertEquals(result.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile))
    }
  }

  // ------------------------------------------------------------------ caching, flyweight, metrics isolation

  test("CelEnvironment shares immutable compiler and runtime flyweights") {
    assert(CelEnvironment.compiler eq CelEnvironment.compiler)
    assert(CelEnvironment.runtime eq CelEnvironment.runtime)
  }

  test("warm cache hits reuse prepared programs without recompiling") {
    for {
      count <- counting
      source = "record.value.status == 'FAILED'"
      results <- countedEngine(count.metrics)
        .use { port =>
          for {
            id <- orFail(port.register(source))
            p1 <- orFail(port.predicate(id, Some(source)))
            p2 <- orFail(port.predicate(id, None))
            r1 <- p1.test(record)
            r2 <- p2.test(record)
            r3 <- port.test(source, record)
          } yield (r1, r2, r3)
        }
      recorded <- count.calls.get
    } yield {
      assertEquals(results, (Right(true), Right(true), Right(true)))
      // One compile, and no error counted for three evaluations that all decided.
      assertEquals(recorded, List("compiled" -> "success"))
    }
  }

  test("a compile failure is counted exactly once, as a failed compilation and not as a record error") {
    for {
      count <- counting
      result <- countedEngine(count.metrics).use(_.register("record.partition =="))
      recorded <- count.calls.get
    } yield {
      assertEquals(result.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile))
      assertEquals(recorded, List("compiled" -> "failure"))
    }
  }

  test("every runtime error during a browse is counted once, as errored(runtime)") {
    // The number on the operator's dashboard and the `filterErrors` on the user's screen are the same
    // number, record for record — so three undecidable records are three increments, not one and not none.
    val source = "record.value.nosuchfield == 'x'"
    val records = 3
    for {
      count <- counting
      results <- countedEngine(count.metrics).use { port =>
        for {
          id <- orFail(port.register(source))
          predicate <- orFail(port.predicate(id, None))
          results <- List.fill(records)(record).traverse(predicate.test)
        } yield results
      }
      recorded <- count.calls.get
    } yield {
      assert(results.forall(_.left.exists(_.kind == "runtime")), results.toString)
      assertEquals(recorded, ("compiled" -> "success") :: List.fill(records)("errored" -> "runtime"))
    }
  }

  test("a 64-bit FilterId cache collision is detected and recompiled when source is supplied") {
    val realSource = "record.partition == 3"
    val collidingSource = "record.partition == 999"
    val id = FilterId.of(realSource)

    BoundedCache
      .makeEither[IO, String, KuiError, CelFilterEngine.PreparedProgram](
        "filter.programs",
        cluster,
        generous.cacheSize,
        Some(generous.cacheTtl),
        CacheMetrics.noop[IO]
      )
      .use { cache =>
        val collidingAst = CelEnvironment.compiler.compile(collidingSource).getAst
        val collidingEntry = CelFilterEngine.PreparedProgram(
          source = collidingSource,
          program = CelEnvironment.runtime.createProgram(collidingAst),
          neededDynamicFields = Set.empty
        )
        val port = CelFilterEngine.fromCache[IO](generous, FilterMetrics.noop[IO], cache)

        for {
          _ <- cache.put(id.value, collidingEntry)
          // With source supplied, collision is detected and `realSource` is compiled and evaluated.
          predicate <- orFail(port.predicate(id, Some(realSource)))
          matched <- predicate.test(record)
          // The cache entry is refreshed with `realSource`, so subsequent `test` also matches.
          tested <- port.test(realSource, record)
        } yield {
          assertEquals(matched, Right(true))
          assertEquals(tested, Right(true))
        }
      }
  }

  test("failing FilterMetrics never break register, predicate, test, or runtime error reporting") {
    val shortDeadline = generous.copy(maxSourceBytes = 64, evaluationDeadline = 50.millis)
    val oversizedSource = "record.partition == 0" + (" " * 100)

    val brokenVariants: List[(String, FilterMetrics[IO])] = List(
      "raised" -> new FilterMetrics[IO] {
        def compiled(outcome: String): IO[Unit] = IO.raiseError(new RuntimeException("metrics down"))
        def errored(kind: String): IO[Unit] = IO.raiseError(new RuntimeException("metrics down"))
      },
      "sync-throw" -> new FilterMetrics[IO] {
        def compiled(outcome: String): IO[Unit] = throw new IllegalStateException("metrics threw sync")
        def errored(kind: String): IO[Unit] = throw new IllegalStateException("metrics threw sync")
      }
    )

    brokenVariants.traverse_ { case (label, brokenMetrics) =>
      val started = new java.util.concurrent.CountDownLatch(1)
      val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
      val stalling = record.copy(headers = new StallingHeaders(started, 20.seconds, interrupted))

      CelFilterEngine
        .resource[IO](cluster, shortDeadline, brokenMetrics, CacheMetrics.noop[IO])
        .use { port =>
          for {
            oversizedReg <- port.register(oversizedSource)
            oversizedTest <- port.test(oversizedSource, record)
            badCompile <- port.register("record.partition ==")
            goodId <- orFail(port.register("record.partition == 3"))
            goodPred <- orFail(port.predicate(goodId, Some("record.partition == 3")))
            goodResult <- goodPred.test(record)
            runtimeId <- orFail(port.register("record.value.nosuchfield == 'x'"))
            runtimePred <- orFail(port.predicate(runtimeId, None))
            runtimeErr <- runtimePred.test(record)
            timeoutId <- orFail(port.register("size(record.headers) > 0"))
            timeoutPred <- orFail(port.predicate(timeoutId, None))
            timeoutErr <- timeoutPred.test(stalling)
            testOk <- port.test("record.partition == 3", record)
          } yield {
            assertEquals(oversizedReg.swap.toOption.map(_.code), Some(ErrorCode.Validation), clue = label)
            assertEquals(oversizedTest.swap.toOption.map(_.code), Some(ErrorCode.Validation), clue = label)
            assertEquals(badCompile.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile), clue = label)
            assertEquals(goodResult, Right(true), clue = label)
            assert(runtimeErr.left.exists(_.kind == "runtime"), s"[$label] $runtimeErr")
            assert(timeoutErr.left.exists(_.kind == "timeout"), s"[$label] $timeoutErr")
            assertEquals(testOk, Right(true), clue = label)
          }
        }
    }
  }

  private def interceptingCompiler(
      onCompile: String => dev.cel.common.CelValidationResult
  ): CelCompiler = {
    val delegate = CelEnvironment.compiler
    val handler = new InvocationHandler {
      def invoke(proxy: Object, method: Method, args: Array[Object]): Object =
        if method.getName == "compile" && args != null && args.length == 1 && args(0).isInstanceOf[String]
        then onCompile(args(0).asInstanceOf[String])
        else method.invoke(delegate, args*)
    }
    Proxy
      .newProxyInstance(classOf[CelCompiler].getClassLoader, Array(classOf[CelCompiler]), handler)
      .asInstanceOf[CelCompiler]
  }

  test("concurrent cold misses compile exactly once through single-flight cache") {
    val source = "record.partition == 3 && record.value.status == 'FAILED'"
    val id = FilterId.of(source)
    val totalCallers = 7
    val compileCalls = new AtomicInteger(0)
    val enteredCompile = new CountDownLatch(1)
    val releaseCompile = new CountDownLatch(1)

    val blockingCompiler = interceptingCompiler { src =>
      val _ = compileCalls.incrementAndGet()
      enteredCompile.countDown()
      val _ = releaseCompile.await()
      CelEnvironment.compiler.compile(src)
    }

    val program = for {
      count <- counting
      enteredCallers <- Ref.of[IO, Int](0)
      allEntered <- Deferred[IO, Unit]
      results <- BoundedCache
        .makeEither[IO, String, KuiError, CelFilterEngine.PreparedProgram](
          "filter.programs",
          cluster,
          generous.cacheSize,
          Some(generous.cacheTtl),
          CacheMetrics.noop[IO]
        )
        .use { cache =>
          val observedCache =
            new TypedBoundedCache[IO, String, KuiError, CelFilterEngine.PreparedProgram] {
              def get(key: String): IO[Option[CelFilterEngine.PreparedProgram]] = cache.get(key)
              def getOrLoad(key: String)(
                  load: => IO[CelFilterEngine.PreparedProgram]
              ): IO[CelFilterEngine.PreparedProgram] = cache.getOrLoad(key)(load)
              def getOrLoadEither(key: String)(
                  load: => IO[Either[KuiError, CelFilterEngine.PreparedProgram]]
              ): IO[Either[KuiError, CelFilterEngine.PreparedProgram]] =
                enteredCallers.updateAndGet(_ + 1).flatMap { seen =>
                  allEntered.complete(()).void.whenA(seen >= totalCallers)
                } *> cache.getOrLoadEither(key)(load)
              def put(key: String, value: CelFilterEngine.PreparedProgram): IO[Unit] = cache.put(key, value)
              def invalidate(key: String): IO[Unit] = cache.invalidate(key)
              def invalidateAll: IO[Unit] = cache.invalidateAll
              def stats: IO[CacheStats] = cache.stats
            }

          val port = CelFilterEngine.fromCache[IO](generous, count.metrics, observedCache, blockingCompiler)
          for {
            // Kick off the leader and wait until it is inside `compiler.compile`.
            leader <- port.register(source).start
            _ <- IO.interruptible(enteredCompile.await())
            // Launch concurrent cold-miss callers across register, predicate(_, Some), and test.
            followers <- List(
              port.register(source).map(_.map(_ => true)),
              port.register(source).map(_.map(_ => true)),
              port.predicate(id, Some(source)).flatMap {
                case Left(e) => IO.pure(Left(e))
                case Right(p) =>
                  p.test(record).map(_.leftMap(fe => ApplicationError.Invalid(fe.describe, Nil)))
              },
              port.predicate(id, Some(source)).flatMap {
                case Left(e) => IO.pure(Left(e))
                case Right(p) =>
                  p.test(record).map(_.leftMap(fe => ApplicationError.Invalid(fe.describe, Nil)))
              },
              port.test(source, record),
              port.test(source, record)
            ).traverse(_.start)
            // Wait deterministically until all 7 callers have entered `getOrLoadEither`.
            _ <- allEntered.get
            _ <- IO.cede
            _ <- IO(releaseCompile.countDown())
            leaderRes <- leader.joinWithNever
            followerRes <- followers.traverse(_.joinWithNever)
          } yield (leaderRes, followerRes)
        }
      recorded <- count.calls.get
    } yield {
      assertEquals(compileCalls.get(), 1, "concurrent cold misses must invoke compiler.compile once")
      assertEquals(results._1, Right(id))
      assertEquals(results._2, List.fill(6)(Right(true)))
      assertEquals(recorded, List("compiled" -> "success"))
    }

    program.guarantee(IO(releaseCompile.countDown()))
  }

  test("compiler RuntimeException is converted to FilterCompile and never cached") {
    val source = "record.partition == 3"
    val compileCalls = new AtomicInteger(0)
    val shouldThrow = new AtomicBoolean(true)

    val flakyCompiler = interceptingCompiler { src =>
      val _ = compileCalls.incrementAndGet()
      if shouldThrow.get() then throw new IllegalStateException("unexpected antlr defect")
      else CelEnvironment.compiler.compile(src)
    }

    for {
      count <- counting
      outcome <- BoundedCache
        .makeEither[IO, String, KuiError, CelFilterEngine.PreparedProgram](
          "filter.programs",
          cluster,
          generous.cacheSize,
          Some(generous.cacheTtl),
          CacheMetrics.noop[IO]
        )
        .use { cache =>
          val port = CelFilterEngine.fromCache[IO](generous, count.metrics, cache, flakyCompiler)
          for {
            first <- port.register(source)
            _ <- IO(shouldThrow.set(false))
            second <- port.register(source)
          } yield (first, second)
        }
      recorded <- count.calls.get
    } yield {
      assertEquals(outcome._1.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile))
      assertEquals(outcome._2, Right(FilterId.of(source)))
      assertEquals(compileCalls.get(), 2, "failed compilation must not be cached")
      assertEquals(recorded, List("compiled" -> "failure", "compiled" -> "success"))
    }
  }

  private def interceptingRuntime(
      onCreateProgram: CelAbstractSyntaxTree => CelRuntime.Program
  ): CelRuntime = {
    val delegate = CelEnvironment.runtime
    val handler = new InvocationHandler {
      def invoke(proxy: Object, method: Method, args: Array[Object]): Object =
        if method.getName == "createProgram" && args != null && args.length == 1 &&
          args(0).isInstanceOf[CelAbstractSyntaxTree]
        then onCreateProgram(args(0).asInstanceOf[CelAbstractSyntaxTree])
        else method.invoke(delegate, args*)
    }
    Proxy
      .newProxyInstance(classOf[CelRuntime].getClassLoader, Array(classOf[CelRuntime]), handler)
      .asInstanceOf[CelRuntime]
  }

  test("runtime.createProgram failure fails honestly as FilterCompile and is never cached") {
    val source = "record.partition == 3"
    val id = FilterId.of(source)
    val planCalls = new AtomicInteger(0)
    val shouldFail = new AtomicBoolean(true)

    val flakyRuntime = interceptingRuntime { ast =>
      val _ = planCalls.incrementAndGet()
      if shouldFail.get() then throw new IllegalStateException("program planning failed")
      else CelEnvironment.runtime.createProgram(ast)
    }

    for {
      count <- counting
      outcome <- BoundedCache
        .makeEither[IO, String, KuiError, CelFilterEngine.PreparedProgram](
          "filter.programs",
          cluster,
          generous.cacheSize,
          Some(generous.cacheTtl),
          CacheMetrics.noop[IO]
        )
        .use { cache =>
          val port =
            CelFilterEngine
              .fromCache[IO](generous, count.metrics, cache, CelEnvironment.compiler, flakyRuntime)
          for {
            failedRegister <- port.register(source)
            failedPredicate <- port.predicate(id, Some(source))
            failedTest <- port.test(source, record)
            cachedAfterFailures <- cache.get(id.value)
            _ <- IO(shouldFail.set(false))
            succeededRegister <- port.register(source)
            succeededTest <- port.test(source, record)
          } yield (
            failedRegister,
            failedPredicate,
            failedTest,
            cachedAfterFailures,
            succeededRegister,
            succeededTest
          )
        }
      recorded <- count.calls.get
    } yield {
      assertEquals(outcome._1.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile))
      assertEquals(outcome._2.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile))
      assertEquals(outcome._3.swap.toOption.map(_.code), Some(ErrorCode.FilterCompile))
      assertEquals(outcome._4, None, "a failed createProgram must never be cached")
      assertEquals(outcome._5, Right(id))
      assertEquals(outcome._6, Right(true))
      assertEquals(
        planCalls.get(),
        4,
        "each failed call and the final succeeding call must invoke createProgram"
      )
      assertEquals(
        recorded,
        List(
          "compiled" -> "failure",
          "compiled" -> "failure",
          "compiled" -> "failure",
          "compiled" -> "success"
        )
      )
    }
  }

  test("concurrent resource acquisitions initialize flyweights cleanly and evaluate filters") {
    val source = "record.partition == 3 && record.value.status == 'FAILED'"
    List
      .fill(8)(
        engine().use(port => port.test(source, record))
      )
      .parSequence
      .map(results => assertEquals(results, List.fill(8)(Right(true))))
  }

  test("oversized filterSource fails fast before hashing, cache access, or compilation") {
    val limits = generous.copy(maxSourceBytes = 32)
    // Multibyte UTF-8 source: 11 emoji = 22 UTF-16 chars (<= 32) but 44 UTF-8 bytes (> 32).
    val oversizedMultibyte = s"'${"\uD83D\uDE00" * 11}' != ''"
    val oversizedBytes = oversizedMultibyte.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
    assert(oversizedMultibyte.length <= 32 && oversizedBytes > 32)

    val compileCalls = new AtomicInteger(0)
    val cacheGetCalls = new AtomicInteger(0)
    val cacheLoadCalls = new AtomicInteger(0)

    val countingCompiler = interceptingCompiler { src =>
      val _ = compileCalls.incrementAndGet()
      CelEnvironment.compiler.compile(src)
    }

    for {
      count <- counting
      results <- BoundedCache
        .makeEither[IO, String, KuiError, CelFilterEngine.PreparedProgram](
          "filter.programs",
          cluster,
          limits.cacheSize,
          Some(limits.cacheTtl),
          CacheMetrics.noop[IO]
        )
        .use { cache =>
          val observedCache =
            new TypedBoundedCache[IO, String, KuiError, CelFilterEngine.PreparedProgram] {
              def get(key: String): IO[Option[CelFilterEngine.PreparedProgram]] =
                IO(cacheGetCalls.incrementAndGet()) *> cache.get(key)
              def getOrLoad(key: String)(
                  load: => IO[CelFilterEngine.PreparedProgram]
              ): IO[CelFilterEngine.PreparedProgram] =
                IO(cacheLoadCalls.incrementAndGet()) *> cache.getOrLoad(key)(load)
              def getOrLoadEither(key: String)(
                  load: => IO[Either[KuiError, CelFilterEngine.PreparedProgram]]
              ): IO[Either[KuiError, CelFilterEngine.PreparedProgram]] =
                IO(cacheLoadCalls.incrementAndGet()) *> cache.getOrLoadEither(key)(load)
              def put(key: String, value: CelFilterEngine.PreparedProgram): IO[Unit] = cache.put(key, value)
              def invalidate(key: String): IO[Unit] = cache.invalidate(key)
              def invalidateAll: IO[Unit] = cache.invalidateAll
              def stats: IO[CacheStats] = cache.stats
            }

          val port = CelFilterEngine.fromCache[IO](limits, count.metrics, observedCache, countingCompiler)
          val unrelatedId = FilterId.of("record.partition == 0")
          val matchingId = FilterId.of(oversizedMultibyte)
          for {
            reg <- port.register(oversizedMultibyte)
            tested <- port.test(oversizedMultibyte, record)
            predMismatchId <- port.predicate(unrelatedId, Some(oversizedMultibyte))
            predMatchId <- port.predicate(matchingId, Some(oversizedMultibyte))
          } yield (reg, tested, predMismatchId, predMatchId)
        }
      recorded <- count.calls.get
    } yield {
      val expectedError = ApplicationError.Invalid(
        s"the filter is $oversizedBytes bytes and the limit is 32",
        List(kui.kernel.error.FieldError.of("filterSource", "at most 32 bytes"))
      )
      assertEquals(results._1, Left(expectedError))
      assertEquals(results._2, Left(expectedError))
      assertEquals(results._3, Left(expectedError))
      assertEquals(results._4, Left(expectedError))
      assertEquals(compileCalls.get(), 0, "oversized source must not invoke compiler")
      assertEquals(cacheGetCalls.get(), 0, "oversized source must not probe cache")
      assertEquals(cacheLoadCalls.get(), 0, "oversized source must not enter cache lock/loader")
      assertEquals(
        recorded,
        List("compiled" -> "failure", "compiled" -> "failure"),
        "register and test must preserve compile-failure metrics on size rejection"
      )
    }
  }

  test("evaluate returns typed FilterTestOutcome without conflating runtime FilterError with KuiError") {
    val shortDeadline = generous.copy(evaluationDeadline = 50.millis)
    val started = new java.util.concurrent.CountDownLatch(1)
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val stalling = record.copy(headers = new StallingHeaders(started, 20.seconds, interrupted))
    val oversizedSource = "record.partition == 0" + (" " * (shortDeadline.maxSourceBytes + 1))

    engine(shortDeadline).use { port =>
      for {
        matched <- port.evaluate("record.value.status == 'FAILED'", record)
        unmatched <- port.evaluate("record.value.status == 'PAID'", record)
        runtimeFailed <- port.evaluate("record.value.nosuchfield == 'x'", record)
        nonBoolFailed <- port.evaluate("1 + 1", record)
        timedOut <- port.evaluate("size(record.headers) > 0", stalling)
        compileFailed <- port.evaluate("record.partition ==", record)
        oversized <- port.evaluate(oversizedSource, record)
        legacyRuntime <- port.test("record.value.nosuchfield == 'x'", record)
      } yield {
        assertEquals(matched, Right(FilterTestOutcome.Matched))
        assertEquals(unmatched, Right(FilterTestOutcome.DidNotMatch))

        runtimeFailed match {
          case Right(FilterTestOutcome.Failed(FilterError.Runtime(msg))) => assert(msg.nonEmpty)
          case other => fail(s"expected Right(Failed(Runtime)), got $other")
        }

        nonBoolFailed match {
          case Right(FilterTestOutcome.Failed(FilterError.Runtime(msg))) =>
            assert(msg.contains("true or false"), msg)
          case other => fail(s"expected Right(Failed(Runtime)) for non-boolean, got $other")
        }

        timedOut match {
          case Right(FilterTestOutcome.Failed(FilterError.Timeout(afterMs))) =>
            assertEquals(afterMs, 50L)
          case other => fail(s"expected Right(Failed(Timeout)), got $other")
        }

        assertEquals(compileFailed.left.map(_.code), Left(ErrorCode.FilterCompile))
        assertEquals(oversized.left.map(_.code), Left(ErrorCode.Validation))
        assertEquals(oversized.left.map(_.details.flatMap(_.field)), Left(List("filterSource")))

        legacyRuntime match {
          case Left(error) =>
            assertEquals(error.code, ErrorCode.Validation)
            assertEquals(error.details, Nil)
            assert(error.message.nonEmpty)
          case Right(value) => fail(s"expected legacy test Left(Validation), got Right($value)")
        }
      }
    }
  }

  test("MessageFilterPort default evaluate delegates compatibly to test") {
    def stubPort(result: Either[KuiError, Boolean]): MessageFilterPort[IO] =
      new MessageFilterPort[IO] {
        def register(source: String): IO[Either[KuiError, FilterId]] =
          IO.raiseError(new AssertionError("unused"))
        def predicate(id: FilterId, source: Option[String]): IO[Either[KuiError, MessagePredicate[IO]]] =
          IO.raiseError(new AssertionError("unused"))
        def test(source: String, sample: FilterableRecord): IO[Either[KuiError, Boolean]] =
          IO.pure(result)
      }

    val detailValidation = ApplicationError.Invalid(
      "too large",
      List(kui.kernel.error.FieldError.of("filterSource", "at most 8192 bytes"))
    )
    val compileError = ApplicationError.FilterCompile("syntax error", Nil)

    for {
      matched <- stubPort(Right(true)).evaluate("true", record)
      unmatched <- stubPort(Right(false)).evaluate("false", record)
      runtime <- stubPort(Left(ApplicationError.Invalid("no such key", Nil))).evaluate("x", record)
      validation <- stubPort(Left(detailValidation)).evaluate("x", record)
      compile <- stubPort(Left(compileError)).evaluate("x", record)
    } yield {
      assertEquals(matched, Right(FilterTestOutcome.Matched))
      assertEquals(unmatched, Right(FilterTestOutcome.DidNotMatch))
      assertEquals(runtime, Right(FilterTestOutcome.Failed(FilterError.Runtime("no such key"))))
      assertEquals(validation, Left(detailValidation))
      assertEquals(compile, Left(compileError))
    }
  }
}
