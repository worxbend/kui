package kui.message.domain

import java.time.{Duration, Instant}

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, TopicName}

/** A track query is the one request in M3 that can ask a broker for a month of several topics at once, so
  * every bound on it is checked here rather than trusted to the use case.
  */
final class TrackQuerySuite extends ScalaCheckSuite {

  private val cluster = ClusterId.unsafe("local")
  private val orders = TopicName.unsafe("orders")
  private val payments = TopicName.unsafe("payments")
  private val t0 = Instant.parse("2026-09-01T00:00:00Z")

  private def build(
      topics: List[TopicName] = List(orders, payments),
      from: Instant = t0,
      until: Instant = t0.plusSeconds(3600),
      matcher: TrackMatch = TrackMatch(MatchSource.Header("orderId"), MatchOperator.Equals, "4471"),
      limit: Option[Int] = None,
      correlationKey: Option[CorrelationKey] = None,
      maxWindow: Duration = TrackQuery.DefaultMaxWindow,
      maxLimit: Int = TrackQuery.DefaultLimit
  ) =
    TrackQuery.of(
      cluster = cluster,
      topics = topics,
      from = from,
      until = until,
      matcher = matcher,
      limit = limit,
      isolation = None,
      correlationKey = correlationKey,
      maxWindow = maxWindow,
      maxLimit = maxLimit
    )

  private def assertValidationField(
      attempt: Either[KuiError, TrackQuery],
      expectedField: String,
      clue: String = ""
  ): Unit =
    attempt match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation, clue)
        assertEquals(error.details.flatMap(_.field), List(expectedField), clue)
      case Right(query) =>
        fail(s"expected validation rejection on '$expectedField' ($clue), got $query")
    }

  test("windowIsMandatoryAndOrdered") {
    assertValidationField(build(until = t0.minusSeconds(1)), "until", "an end before the start")
    assertValidationField(
      build(until = t0),
      "until",
      "a zero-width window scans nothing and is a caller mistake"
    )
    assertEquals(
      build(until = t0.plusSeconds(1)).map(q => (q.from, q.until)),
      Right((t0, t0.plusSeconds(1)))
    )
  }

  test("windowEndpointsMustBeNonNegativeEpochMilliseconds") {
    val overflow = Instant.ofEpochSecond(Long.MaxValue / 1000L + 1L)

    List(Instant.EPOCH.minusMillis(1), Instant.MIN, overflow, Instant.MAX).foreach { bad =>
      build(from = bad, until = t0) match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation)
          assertEquals(error.details.flatMap(_.field), List("from"), s"for from=$bad")
        case Right(query) => fail(s"expected out-of-range from=$bad to be rejected, got $query")
      }
    }

    List(Instant.EPOCH.minusMillis(1), Instant.MIN, overflow, Instant.MAX).foreach { bad =>
      build(from = t0, until = bad) match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation)
          assertEquals(error.details.flatMap(_.field), List("until"), s"for until=$bad")
        case Right(query) => fail(s"expected out-of-range until=$bad to be rejected, got $query")
      }
    }

    // Both endpoints extreme must not throw ArithmeticException in Duration.between or toEpochMilli.
    assertEquals(
      build(from = Instant.MIN, until = Instant.MAX).left.map(_.code),
      Left(ErrorCode.Validation)
    )

    // Epoch itself is valid as the inclusive lower bound.
    assertEquals(
      build(from = Instant.EPOCH, until = Instant.EPOCH.plusMillis(1)).map(q => (q.from, q.until)),
      Right((Instant.EPOCH, Instant.EPOCH.plusMillis(1)))
    )
  }

  test("windowWidthIsBounded") {
    assertValidationField(build(until = t0.plus(Duration.ofDays(8))), "until")
    assertEquals(
      build(until = t0.plus(Duration.ofDays(7))).map(q => (q.from, q.until)),
      Right((t0, t0.plus(Duration.ofDays(7))))
    )
    // and the ceiling is configuration, not a constant
    assertValidationField(build(until = t0.plusSeconds(120), maxWindow = Duration.ofSeconds(60)), "until")
  }

  test("matchSourceIsExplicit") {
    // There is no constructor that defaults the source (DEVPLAN §10 D12). The reference product sends an
    // empty string for "the value", which turns a header search with a forgotten name into a value search
    // that returns plausible, wrong results instead of failing.
    assertValidationField(
      build(matcher = TrackMatch(MatchSource.Header(""), MatchOperator.Equals, "x")),
      "match.source"
    )
    assertValidationField(
      build(matcher = TrackMatch(MatchSource.Header(""), MatchOperator.Regex, "order-\\d+")),
      "match.source"
    )

    val headerRegex = TrackMatch(MatchSource.Header("orderId"), MatchOperator.Regex, "order-\\d+")
    val valueContains = TrackMatch(MatchSource.Value, MatchOperator.Contains, "x")
    val keyContains = TrackMatch(MatchSource.Key, MatchOperator.Contains, "x")

    assertEquals(build(matcher = headerRegex).map(_.matcher), Right(headerRegex))
    assertEquals(build(matcher = valueContains).map(_.matcher), Right(valueContains))
    assertEquals(build(matcher = keyContains).map(_.matcher), Right(keyContains))
  }

  test("emptyHeaderSourceWithRegexReportsSourceField") {
    build(matcher = TrackMatch(MatchSource.Header(""), MatchOperator.Regex, "order-\\d+")) match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.flatMap(_.field), List("match.source"))
      case Right(query) => fail(s"expected empty header source under regex to be rejected, got $query")
    }
  }

  test("correlationKeyMustBeNonEmptyWhenPresent") {
    val emptyHeader = build(correlationKey = Some(CorrelationKey.Header("")))
    val emptyPath = build(correlationKey = Some(CorrelationKey.JsonPath("")))

    assertEquals(emptyHeader.left.map(_.code), Left(ErrorCode.Validation))
    assertEquals(emptyHeader.left.map(_.details.flatMap(_.field)), Left(List("correlationKey")))
    assertEquals(emptyPath.left.map(_.code), Left(ErrorCode.Validation))
    assertEquals(emptyPath.left.map(_.details.flatMap(_.field)), Left(List("correlationKey")))

    assertEquals(
      build(correlationKey = Some(CorrelationKey.Header("x-correlation-id"))).map(_.correlationKey),
      Right(Some(CorrelationKey.Header("x-correlation-id")))
    )
    assertEquals(
      build(correlationKey = Some(CorrelationKey.JsonPath("$.orderId"))).map(_.correlationKey),
      Right(Some(CorrelationKey.JsonPath("$.orderId")))
    )
  }

  test("regexIsValidatedAtConstruction") {
    // An invalid pattern is a mistake in the request. Left to the scan it would fail on every one of a
    // million records and be reported as a search that found nothing.
    assertValidationField(
      build(matcher = TrackMatch(MatchSource.Value, MatchOperator.Regex, "order-([0-9]+")),
      "match.value"
    )
    val validRegex = TrackMatch(MatchSource.Value, MatchOperator.Regex, "order-([0-9]+)")
    assertEquals(build(matcher = validRegex).map(_.matcher), Right(validRegex))
  }

  test("regexLengthIsBoundedAndSyntaxErrorsDoNotEchoTheFullPattern") {
    val atLimit = "a" * TrackQuery.DefaultMaxRegexLength
    val tooLong = "a" * (TrackQuery.DefaultMaxRegexLength + 1)

    assertEquals(
      build(matcher = TrackMatch(MatchSource.Value, MatchOperator.Regex, atLimit)).map(_.matcher.value),
      Right(atLimit)
    )
    build(matcher = TrackMatch(MatchSource.Value, MatchOperator.Regex, tooLong)) match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.flatMap(_.field), List("match.value"))
      case Right(query) => fail(s"expected oversized regex to be rejected, got $query")
    }

    val sentinel = "secret-marker-" + ("x" * 300) + "("
    build(matcher = TrackMatch(MatchSource.Value, MatchOperator.Regex, sentinel)) match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.flatMap(_.field), List("match.value"))
        val reasons = error.details.flatMap(_.restrictions)
        assert(reasons.nonEmpty)
        reasons.foreach { reason =>
          assert(!reason.contains('\n'), s"expected single-line sanitized reason, got: $reason")
          assert(!reason.contains("secret-marker-"), s"reason echoed offending pattern: $reason")
          assert(reason.length <= 160, s"reason was not bounded: ${reason.length}")
        }
      case Right(query) => fail(s"expected invalid regex to be rejected, got $query")
    }
  }

  test("atLeastOneTopicIsRequiredAndDistinctTopicCountIsBounded") {
    assertValidationField(build(topics = Nil), "topics")
    assertEquals(build(topics = List(orders, orders)).map(_.topics.length), Right(1), "duplicates collapse")

    val atLimit = (1 to TrackQuery.DefaultMaxTopics).toList.map(i => TopicName.unsafe(s"topic-$i"))
    val tooMany = (1 to (TrackQuery.DefaultMaxTopics + 1)).toList.map(i => TopicName.unsafe(s"topic-$i"))
    val duplicated = List.fill(TrackQuery.DefaultMaxTopics + 10)(orders)

    assertEquals(build(topics = atLimit).map(_.topics.length), Right(TrackQuery.DefaultMaxTopics))
    assertEquals(build(topics = duplicated).map(_.topics.length), Right(1))
    build(topics = tooMany) match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.flatMap(_.field), List("topics"))
      case Right(query) => fail(s"expected ${tooMany.size} distinct topics to be rejected, got $query")
    }
  }

  property("theLimitIsAlwaysInsideItsCap") {
    forAll(Gen.option(Gen.chooseNum(Int.MinValue, Int.MaxValue))) { asked =>
      build(limit = asked) match {
        case Right(query) =>
          assert(query.limit >= 1 && query.limit <= TrackQuery.DefaultLimit, s"limit was ${query.limit}")
        case Left(error) => fail(s"a limit should never be refused, got $error")
      }
    }
  }

  test("nonPositiveMaxLimitStillFloorsQueryLimitAtOne") {
    List(Int.MinValue, -100, -1, 0).foreach { nonPositiveMax =>
      List(None, Some(Int.MinValue), Some(-5), Some(0), Some(1), Some(50)).foreach { asked =>
        assertEquals(
          build(limit = asked, maxLimit = nonPositiveMax).map(_.limit),
          Right(1),
          s"for limit=$asked maxLimit=$nonPositiveMax"
        )
      }
    }
  }

  property("theLimitIsAlwaysAtLeastOneRegardlessOfConfiguredMaxLimit") {
    val maxLimitGen = Gen.oneOf(
      Gen.const(Int.MinValue),
      Gen.const(-1),
      Gen.const(0),
      Gen.const(1),
      Gen.chooseNum(-100, 5000)
    )
    forAll(Gen.option(Gen.chooseNum(Int.MinValue, Int.MaxValue)), maxLimitGen) { (asked, maxLimit) =>
      val effectiveMax = math.max(1, maxLimit)
      build(limit = asked, maxLimit = maxLimit) match {
        case Right(query) =>
          assert(
            query.limit >= 1 && query.limit <= effectiveMax,
            s"limit=${query.limit} outside [1, $effectiveMax] for asked=$asked, maxLimit=$maxLimit"
          )
        case Left(error) => fail(s"a limit should never be refused, got $error")
      }
    }
  }

  property("everyRejectionIsAValidationErrorNamingAField") {
    val rejections = Gen.oneOf(
      build(topics = Nil),
      build(from = Instant.EPOCH.minusMillis(1)),
      build(from = Instant.MIN),
      build(until = Instant.MAX),
      build(until = t0.minusSeconds(1)),
      build(until = t0.plus(Duration.ofDays(30))),
      build(matcher = TrackMatch(MatchSource.Value, MatchOperator.Regex, "((")),
      build(matcher = TrackMatch(MatchSource.Header(""), MatchOperator.Regex, "order-\\d+")),
      build(correlationKey = Some(CorrelationKey.Header(""))),
      build(correlationKey = Some(CorrelationKey.JsonPath("")))
    )

    forAll(rejections) { attempt =>
      attempt match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation)
          assert(
            error.details.forall(_.field.exists(_.nonEmpty)),
            s"a detail names no field: ${error.details}"
          )
        case Right(query) => fail(s"expected a rejection, got $query")
      }
    }
  }

  property("aWellFormedQueryIsAcceptedWhateverTheMatcher") {
    forAll(MessageGenerators.plainMatch) { matcher =>
      assertEquals(build(matcher = matcher).map(_.matcher), Right(matcher), s"refused $matcher")
    }
  }

  test("theOperatorWireSetIsExactlyTheDocumentedSet") {
    assertEquals(
      MatchOperator.All.map(_.wire).sorted,
      List("CONTAINS", "EQUALS", "NOT_CONTAINS", "NOT_EQUALS", "REGEX")
    )
  }

  test("matchOperatorFromParsesExactWireNamesAndRejectsUnknownValues") {
    MatchOperator.All.foreach { operator =>
      assertEquals(MatchOperator.from(operator.wire), Right(operator), s"wire=${operator.wire}")
    }

    List("", "contains", "equals", "STARTS_WITH", "CONTAINS ", "REGEX\n").foreach { bad =>
      MatchOperator.from(bad) match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation, s"for wire='$bad'")
          assertEquals(error.details.flatMap(_.field), List("operator"), s"for wire='$bad'")
          assert(
            error.details.exists(_.restrictions.exists(_.contains("CONTAINS"))),
            s"restrictions should list allowed operators for wire='$bad': ${error.details}"
          )
        case Right(operator) =>
          fail(s"expected MatchOperator.from('$bad') to fail, got $operator")
      }
    }
  }
}
