package kui.message.domain

import java.time.Instant

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.serde.{PayloadKind, SerdeName}
import kui.kernel.{Offset, PartitionId}

/** What a track means, over a field the record does not carry.
  *
  * `PreparedMatch.matches`'s own comment states the rule: a record whose searched field is absent is **not**
  * a hit for a positive operator and **is** a hit for a negative one, *"which is what 'this record does not
  * contain X' has to mean if it is to be usable for finding the messages that are missing something"*. That
  * is the whole feature — an operator tracking a missing correlation header — and it was asserted by nothing:
  * rewriting `!subject.exists(_.contains(value))` as `subject.exists(!_.contains(value))` left
  * `./mill libs.__.test + services.*` at 2633/2633 and made every record without the header a miss.
  */
final class TrackMatchingSuite extends ScalaCheckSuite {

  private def decoded(text: String): Decoded =
    Decoded(text, PayloadKind.Text, SerdeName.unsafe("string"), Map.empty)

  private def record(headers: List[RenderedHeader]): DecodedRecord =
    DecodedRecord(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(1L),
      timestamp = Instant.parse("2026-02-01T10:00:00Z"),
      timestampType = TimestampType.CreateTime,
      key = decoded("order-1"),
      value = decoded("{\"total\":12}"),
      headers = headers,
      keySize = 7,
      valueSize = 12,
      headersSize = headers.map(header => header.key.length + header.value.length).sum,
      decodeErrors = Nil
    )

  private def matches(operator: MatchOperator, source: MatchSource, value: String)(
      of: DecodedRecord
  ): Boolean =
    PreparedMatch.of(TrackMatch(source, operator, value)).matches(of)

  private val carries = record(List(RenderedHeader("correlation-id", "abc-123")))
  private val missing = record(List(RenderedHeader("trace-id", "abc-123")))

  test("a record missing the header is a hit for NOT_CONTAINS, which is the point of tracking one") {
    assert(matches(MatchOperator.NotContains, MatchSource.Header("correlation-id"), "abc")(missing))
  }

  test("a record missing the header is a hit for NOT_EQUALS too") {
    assert(matches(MatchOperator.NotEquals, MatchSource.Header("correlation-id"), "abc-123")(missing))
  }

  test("a record missing the header is not a hit for CONTAINS or EQUALS") {
    // The complement, and what makes the two above more than "everything matches".
    assert(!matches(MatchOperator.Contains, MatchSource.Header("correlation-id"), "abc")(missing))
    assert(!matches(MatchOperator.Equals, MatchSource.Header("correlation-id"), "abc-123")(missing))
  }

  test("a record that carries the header is judged on its value and not on its presence") {
    assert(matches(MatchOperator.Contains, MatchSource.Header("correlation-id"), "abc")(carries))
    assert(!matches(MatchOperator.NotContains, MatchSource.Header("correlation-id"), "abc")(carries))
    assert(matches(MatchOperator.NotContains, MatchSource.Header("correlation-id"), "zzz")(carries))
  }

  test("a regex that cannot be applied answers false rather than failing the scan at its millionth record") {
    // `TrackQuery.of` refuses an invalid pattern, so this cannot arrive from a request; the guard exists
    // so that a matcher can never throw a scan away, and it is cheap to state.
    assert(!matches(MatchOperator.Regex, MatchSource.Header("correlation-id"), "abc")(missing))
    assert(matches(MatchOperator.Regex, MatchSource.Header("correlation-id"), "abc-\\d+")(carries))
  }

  test("a regex that overflows the matcher's stack is a miss, not a fatal error that stops the process") {
    // `(a|b)*c` recurses once per repetition, and over 10,000 characters it throws `StackOverflowError`
    // long before the 50 ms deadline fires. Uncaught, that error is fatal to cats-effect, which shuts down
    // every runtime in the process: one track request would have taken the server with it.
    val deep = carries.copy(value = decoded("ab" * 5000), valueSize = 10_000)

    assert(!matches(MatchOperator.Regex, MatchSource.Value, "(a|b)*c")(deep))
  }

  test("a matcher that overflowed once still answers the next record") {
    val prepared = PreparedMatch.of(TrackMatch(MatchSource.Value, MatchOperator.Regex, "(a|b)*c"))

    assert(!prepared.matches(carries.copy(value = decoded("ab" * 5000), valueSize = 10_000)))
    assert(prepared.matches(carries.copy(value = decoded("abac"), valueSize = 4)))
  }

  test("only the stack overflow is recovered among fatal errors; the rest still propagate") {
    assert(PreparedMatch.recovered(new StackOverflowError("deep")))
    assert(PreparedMatch.recovered(new IllegalStateException("ordinary")))
    assert(!PreparedMatch.recovered(new OutOfMemoryError("heap")))
    assert(!PreparedMatch.recovered(new InterruptedException("stop")))
    assert(!PreparedMatch.recovered(new LinkageError("classpath")))
  }

  test("PreparedMatch.of recovers a StackOverflowError during Pattern.compile as a non-matching predicate") {
    val deeplyNested = "(" * 10000 + "a" + ")" * 10000
    val prepared = PreparedMatch.of(TrackMatch(MatchSource.Value, MatchOperator.Regex, deeplyNested))

    assert(!prepared.matches(carries))
  }

  test("a catastrophic backtracking regex is aborted by the deadline guard and answered as a miss") {
    val evil = carries.copy(value = decoded("a" * 40 + "!"), valueSize = 41)

    assert(!matches(MatchOperator.Regex, MatchSource.Value, "(a+)+$")(evil))
  }

  test("key and value are always present, so a negative operator over them reads the text") {
    assert(matches(MatchOperator.NotContains, MatchSource.Value, "refund")(carries))
    assert(!matches(MatchOperator.NotContains, MatchSource.Key, "order")(carries))
  }

  test("an absent key is a miss for positive operators and a hit for negative ones") {
    val keyless = carries.copy(key = Decoded.absent(SerdeName.unsafe("string")), keySize = 0)

    assert(!matches(MatchOperator.Equals, MatchSource.Key, "")(keyless))
    assert(!matches(MatchOperator.Contains, MatchSource.Key, "")(keyless))
    assert(!matches(MatchOperator.Regex, MatchSource.Key, "^$")(keyless))
    assert(!matches(MatchOperator.Regex, MatchSource.Key, ".*")(keyless))

    assert(matches(MatchOperator.NotEquals, MatchSource.Key, "")(keyless))
    assert(matches(MatchOperator.NotContains, MatchSource.Key, "")(keyless))
    assert(matches(MatchOperator.NotEquals, MatchSource.Key, "order-1")(keyless))
    assert(matches(MatchOperator.NotContains, MatchSource.Key, "order")(keyless))
  }

  test("a tombstone's absent value is a miss for positive operators and a hit for negative ones") {
    val tombstone = carries.copy(value = Decoded.absent(SerdeName.unsafe("string")), valueSize = 0)

    assert(!matches(MatchOperator.Equals, MatchSource.Value, "")(tombstone))
    assert(!matches(MatchOperator.Contains, MatchSource.Value, "")(tombstone))
    assert(!matches(MatchOperator.Regex, MatchSource.Value, "^$")(tombstone))
    assert(!matches(MatchOperator.Regex, MatchSource.Value, ".*")(tombstone))

    assert(matches(MatchOperator.NotEquals, MatchSource.Value, "")(tombstone))
    assert(matches(MatchOperator.NotContains, MatchSource.Value, "")(tombstone))
    assert(matches(MatchOperator.NotEquals, MatchSource.Value, "payload")(tombstone))
    assert(matches(MatchOperator.NotContains, MatchSource.Value, "payload")(tombstone))
  }

  test("a present empty string still matches empty patterns and fails negative empty operators") {
    val emptyPayload = carries.copy(key = decoded(""), value = decoded(""), keySize = 0, valueSize = 0)

    List(MatchSource.Key, MatchSource.Value).foreach { source =>
      assert(matches(MatchOperator.Equals, source, "")(emptyPayload))
      assert(matches(MatchOperator.Contains, source, "")(emptyPayload))
      assert(matches(MatchOperator.Regex, source, "^$")(emptyPayload))
      assert(matches(MatchOperator.Regex, source, ".*")(emptyPayload))

      assert(!matches(MatchOperator.NotEquals, source, "")(emptyPayload))
      assert(!matches(MatchOperator.NotContains, source, "")(emptyPayload))
      assert(matches(MatchOperator.NotEquals, source, "non-empty")(emptyPayload))
      assert(matches(MatchOperator.NotContains, source, "non-empty")(emptyPayload))
    }
  }

  test("duplicate Kafka headers with the same key are all inspected by positive and negative operators") {
    val duplicated = record(
      List(
        RenderedHeader("x-tag", "first-value"),
        RenderedHeader("other", "unrelated"),
        RenderedHeader("x-tag", "second-target-42")
      )
    )
    val source = MatchSource.Header("x-tag")

    // Positive operators match when any header with that key satisfies the predicate.
    assert(matches(MatchOperator.Equals, source, "first-value")(duplicated))
    assert(matches(MatchOperator.Equals, source, "second-target-42")(duplicated))
    assert(matches(MatchOperator.Contains, source, "target")(duplicated))
    assert(matches(MatchOperator.Regex, source, "target-\\d+")(duplicated))

    // Negative operators preserve De Morgan duality: false if ANY header with that key matches.
    assert(!matches(MatchOperator.NotEquals, source, "first-value")(duplicated))
    assert(!matches(MatchOperator.NotEquals, source, "second-target-42")(duplicated))
    assert(!matches(MatchOperator.NotContains, source, "target")(duplicated))
    assert(!matches(MatchOperator.NotContains, source, "first")(duplicated))

    // When none of the duplicate headers match, positive operators are false and negative operators are true.
    assert(!matches(MatchOperator.Equals, source, "unrelated")(duplicated))
    assert(!matches(MatchOperator.Contains, source, "unrelated")(duplicated))
    assert(!matches(MatchOperator.Regex, source, "missing")(duplicated))
    assert(matches(MatchOperator.NotEquals, source, "unrelated")(duplicated))
    assert(matches(MatchOperator.NotContains, source, "unrelated")(duplicated))
  }

  test("duplicate headers share one regex CPU budget instead of multiplying it per header") {
    val evilHeaders = List.fill(80)(RenderedHeader("x-evil", "a" * 40 + "!"))
    val prepared = PreparedMatch.of(TrackMatch(MatchSource.Header("x-evil"), MatchOperator.Regex, "(a+)+$"))
    val budgetNanos = 25_000_000L // 25 ms shared across all 80 headers

    val started = System.nanoTime()
    val hit = prepared.matchesWithin(record(evilHeaders), budgetNanos)
    val elapsedMs = (System.nanoTime() - started) / 1_000_000L

    assert(!hit)
    // Without a shared deadline, 80 headers * 25 ms = 2,000 ms (or 80 * 50 ms = 4,000 ms).
    assert(elapsedMs < 500L, s"duplicate headers multiplied regex budget: elapsed=${elapsedMs}ms")
  }

  test("matchesWithin aborts immediately for non-positive regex budgets and handles huge budgets safely") {
    val valuePrepared = PreparedMatch.of(TrackMatch(MatchSource.Value, MatchOperator.Regex, "total"))
    val headerPrepared =
      PreparedMatch.of(TrackMatch(MatchSource.Header("correlation-id"), MatchOperator.Regex, "abc-\\d+"))

    List(0L, -1L, -100L, Long.MinValue).foreach { nonPositive =>
      assert(!valuePrepared.matchesWithin(carries, nonPositive), s"value budget=$nonPositive")
      assert(!headerPrepared.matchesWithin(carries, nonPositive), s"header budget=$nonPositive")
    }
    assert(valuePrepared.matchesWithin(carries, Long.MaxValue))
    assert(headerPrepared.matchesWithin(carries, Long.MaxValue))
    assert(!headerPrepared.matchesWithin(record(Nil), Long.MaxValue))
  }

  private val decodedGen: Gen[Decoded] =
    Gen.frequency(
      1 -> Gen.const(Decoded.absent(SerdeName.String)),
      1 -> Gen.const(decoded("")),
      4 -> Gen.oneOf("order-1", "abc", "abc-123", "xyz").map(decoded),
      4 -> Gen.alphaNumStr.map(decoded)
    )

  private val headerNameGen: Gen[String] =
    Gen.oneOf("correlation-id", "trace-id", "x-tag")

  private val recordGen: Gen[DecodedRecord] =
    for {
      key <- decodedGen
      value <- decodedGen
      headerCount <- Gen.chooseNum(0, 4)
      headers <- Gen.listOfN(
        headerCount,
        Gen.zip(headerNameGen, Gen.oneOf("", "abc", "abc-123", "xyz", "other")).map(RenderedHeader.apply)
      )
    } yield carries.copy(
      key = key,
      value = value,
      headers = headers,
      keySize = key.text.length,
      valueSize = value.text.length,
      headersSize = headers.map(h => h.key.length + h.value.length).sum
    )

  private val sourceGen: Gen[MatchSource] =
    Gen.oneOf(
      Gen.const(MatchSource.Key),
      Gen.const(MatchSource.Value),
      headerNameGen.map(MatchSource.Header.apply)
    )

  private val needleGen: Gen[String] =
    Gen.oneOf("", "abc", "abc-123", "order-1", "xyz", "missing")

  property("NotEquals is the exact logical complement of Equals across key, value, and headers") {
    forAll(recordGen, sourceGen, needleGen) { (rec, source, needle) =>
      assertEquals(
        matches(MatchOperator.NotEquals, source, needle)(rec),
        !matches(MatchOperator.Equals, source, needle)(rec)
      )
    }
  }

  property("NotContains is the exact logical complement of Contains across key, value, and headers") {
    forAll(recordGen, sourceGen, needleGen) { (rec, source, needle) =>
      assertEquals(
        matches(MatchOperator.NotContains, source, needle)(rec),
        !matches(MatchOperator.Contains, source, needle)(rec)
      )
    }
  }

  test("DeadlineGuardedInput slices without copying and preserves CharSequence bounds and toString") {
    val deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos
    val result = scala.util.boundary[Boolean] {
      val label = summon[scala.util.boundary.Label[Boolean]]
      val root = new PreparedMatch.DeadlineGuardedInput("0123456789", 0, 10, label, deadline)
      val mid = root.subSequence(2, 8)
      val nested = mid.subSequence(1, 5)

      assertEquals(mid.length(), 6)
      assertEquals(mid.charAt(0), '2')
      assertEquals(mid.charAt(5), '7')
      assertEquals(mid.toString, "234567")

      assertEquals(nested.length(), 4)
      assertEquals(nested.charAt(0), '3')
      assertEquals(nested.charAt(3), '6')
      assertEquals(nested.toString, "3456")

      val _ = intercept[IndexOutOfBoundsException](mid.charAt(6))
      val _ = intercept[IndexOutOfBoundsException](mid.charAt(-1))
      val _ = intercept[IndexOutOfBoundsException](mid.subSequence(2, 7))
      true
    }
    assert(result)
  }

  test("DeadlineGuardedInput breaks immediately on expired deadline during subSequence and charAt") {
    val expired = System.nanoTime() - 1_000_000L
    val viaCharAt = scala.util.boundary[Boolean] {
      val input = new PreparedMatch.DeadlineGuardedInput(
        "abcdef",
        0,
        6,
        summon[scala.util.boundary.Label[Boolean]],
        expired
      )
      val _ = input.charAt(0)
      true
    }
    val viaSubSeq = scala.util.boundary[Boolean] {
      val input = new PreparedMatch.DeadlineGuardedInput(
        "abcdef",
        0,
        6,
        summon[scala.util.boundary.Label[Boolean]],
        expired
      )
      val _ = input.subSequence(1, 3)
      true
    }
    assert(!viaCharAt)
    assert(!viaSubSeq)
  }

  test("DeadlineGuardedInput breaks immediately when the current thread is interrupted") {
    val generousDeadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos
    val outcome = new java.util.concurrent.atomic.AtomicReference[Option[(Boolean, Boolean)]](None)
    val worker = new Thread(() => {
      Thread.currentThread().interrupt()
      val viaCharAt = scala.util.boundary[Boolean] {
        val input = new PreparedMatch.DeadlineGuardedInput(
          "abcdef",
          0,
          6,
          summon[scala.util.boundary.Label[Boolean]],
          generousDeadline
        )
        val _ = input.charAt(0)
        true
      }
      val viaSubSeq = scala.util.boundary[Boolean] {
        val input = new PreparedMatch.DeadlineGuardedInput(
          "abcdef",
          0,
          6,
          summon[scala.util.boundary.Label[Boolean]],
          generousDeadline
        )
        val _ = input.subSequence(1, 3)
        true
      }
      outcome.set(Some((viaCharAt, viaSubSeq)))
    })
    worker.start()
    worker.join(2000L)
    assert(!worker.isAlive, "worker thread did not finish")
    assertEquals(outcome.get(), Some((false, false)))
  }

  test("interrupting a thread mid-backtracking aborts regex evaluation promptly") {
    val evil = carries.copy(value = decoded("a" * 40 + "!"), valueSize = 41)
    val prepared = PreparedMatch.of(TrackMatch(MatchSource.Value, MatchOperator.Regex, "(a+)+$"))
    val entered = new java.util.concurrent.CountDownLatch(1)
    val result = new java.util.concurrent.atomic.AtomicReference[Option[Boolean]](None)
    val elapsedMs = new java.util.concurrent.atomic.AtomicLong(-1L)

    val worker = new Thread(() => {
      val started = System.nanoTime()
      entered.countDown()
      val matched = prepared.matchesWithin(evil, java.time.Duration.ofSeconds(10).toNanos)
      elapsedMs.set((System.nanoTime() - started) / 1_000_000L)
      result.set(Some(matched))
    })
    worker.start()
    assert(entered.await(2L, java.util.concurrent.TimeUnit.SECONDS), "worker did not start")
    Thread.sleep(15L)
    worker.interrupt()
    worker.join(2000L)

    assert(!worker.isAlive, "interrupted regex backtracking thread stayed alive")
    assertEquals(result.get(), Some(false))
    assert(elapsedMs.get() < 2000L, s"interrupted regex took too long: ${elapsedMs.get()}ms")
  }

  test("interrupted thread aborts regex evaluation immediately even on empty text payloads and headers") {
    val emptyRec = carries.copy(
      value = decoded(""),
      headers = List(RenderedHeader("x-empty", ""))
    )
    val valueMatcher = PreparedMatch.of(TrackMatch(MatchSource.Value, MatchOperator.Regex, "^$"))
    val headerMatcher = PreparedMatch.of(TrackMatch(MatchSource.Header("x-empty"), MatchOperator.Regex, "^$"))
    val outcome = new java.util.concurrent.atomic.AtomicReference[Option[(Boolean, Boolean)]](None)

    val worker = new Thread(() => {
      Thread.currentThread().interrupt()
      val valueHit = valueMatcher.matchesWithin(emptyRec, java.time.Duration.ofSeconds(10).toNanos)
      val headerHit = headerMatcher.matchesWithin(emptyRec, java.time.Duration.ofSeconds(10).toNanos)
      outcome.set(Some((valueHit, headerHit)))
    })
    worker.start()
    worker.join(2000L)
    assert(!worker.isAlive, "worker thread did not finish")
    assertEquals(outcome.get(), Some((false, false)))
  }
}
