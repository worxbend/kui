package kui.kernel.search

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** The ranking contract of ADR-038, stated as tests.
  *
  * Two of these are the ADR's own acceptance sentences: `plain` is exactly a naive substring filter, and
  * ranking is stable for equal scores. The rest exist because a matcher that is wrong is not visibly wrong —
  * it just quietly returns the wrong rows.
  */
final class NameIndexSuite extends ScalaCheckSuite {

  /** Names in the shape Kafka actually produces: letters, digits, dots, dashes and underscores. */
  private val nameGen: Gen[String] =
    Gen
      .nonEmptyListOf(Gen.oneOf(Gen.alphaNumChar, Gen.const('.'), Gen.const('-'), Gen.const('_')))
      .map(_.mkString)

  private val namesGen: Gen[List[String]] = Gen.listOf(nameGen)

  private val queryGen: Gen[String] = Gen.oneOf(Gen.const(""), nameGen.map(_.take(6)))

  private val sample: List[String] =
    List("orders", "orders-retry", "__consumer_offsets", "payments")

  // -------------------------------------------------------------------------------------------
  // Plain
  // -------------------------------------------------------------------------------------------

  property("plainIsExactlyASubstringFilter") {
    // ADR-038's stated property, and the one that makes `plain` explainable to a user in one sentence.
    forAll(namesGen, queryGen) { (names: List[String], query: String) =>
      val expected = names.filter(name => lower(name).contains(lower(query)))
      assertEquals(NameIndex.of(names).search(query, SearchMode.Plain), expected)
    }
  }

  property("anEmptyQueryMatchesEverythingInBuildOrder") {
    forAll(namesGen) { (names: List[String]) =>
      assertEquals(NameIndex.of(names).search("", SearchMode.Plain), names)
      assertEquals(NameIndex.of(names).search("", SearchMode.Fts), names)
    }
  }

  test("plainDoesNotPretendToFindATransposition") {
    assertEquals(NameIndex.of(sample).search("odrers", SearchMode.Plain), Nil)
  }

  test("theWorkedExampleFromTheTaskSpec") {
    val index = NameIndex.of(sample)
    assertEquals(index.search("ord", SearchMode.Plain), List("orders", "orders-retry"))
    assertEquals(index.search("", SearchMode.Plain).size, 4)
    assert(index.search("odrers", SearchMode.Fts).contains("orders"))
    assertEquals(index.search("odrers", SearchMode.Plain), Nil)
    assertEquals(index.size, 4)
  }

  // -------------------------------------------------------------------------------------------
  // Ranking
  // -------------------------------------------------------------------------------------------

  property("rankingIsStableForEqualScores") {
    // Every name here scores identically, so the only defensible order is the one the index was built
    // in. Without stability the same request reshuffles between two calls, which reads as data changing.
    forAll(Gen.listOf(Gen.alphaLowerChar).map(_.mkString), Gen.chooseNum(1, 30)) {
      (suffix: String, count: Int) =>
        val names = (1 to count).toList.map(i => s"topic-$i-$suffix")
        val index = NameIndex.of(names)
        assertEquals(index.search("topic", SearchMode.Fts).take(count), names)
    }
  }

  test("ftsFindsATransposition") {
    // The case `plain` cannot: "odrers" shares the trigrams "ers"... and enough of "orders" to score.
    assert(NameIndex.of(sample).search("odrers", SearchMode.Fts).contains("orders"))
  }

  property("ftsIsASupersetOfPlainForQueriesOfThreeOrMore") {
    // Flipping the toggle must never *lose* a result: a user who finds a topic and then switches to
    // fuzzy matching and sees it vanish concludes the search is broken.
    forAll(namesGen, nameGen.map(_.take(6))) { (names: List[String], query: String) =>
      if query.length >= NameIndex.NGram then {
        val index = NameIndex.of(names)
        val plain = index.search(query, SearchMode.Plain).toSet
        val fts = index.search(query, SearchMode.Fts).toSet
        assert(plain.subsetOf(fts), s"plain=$plain fts=$fts for query '$query'")
      }
    }
  }

  test("shortQueriesFallBackToSubstringInFtsMode") {
    val index = NameIndex.of(sample)
    assertEquals(index.search("or", SearchMode.Fts), index.search("or", SearchMode.Plain))
    assertEquals(index.search("p", SearchMode.Fts), List("payments"))
    // Two characters that no name contains find nothing, rather than everything.
    assertEquals(index.search("zq", SearchMode.Fts), Nil)
  }

  test("caseIsIgnoredInBothDirections") {
    val index = NameIndex.of(List("Orders", "PAYMENTS"))
    assertEquals(index.search("orders", SearchMode.Plain), List("Orders"))
    assertEquals(index.search("PaYm", SearchMode.Plain), List("PAYMENTS"))
    assertEquals(index.search("ORDER", SearchMode.Fts), List("Orders"))
  }

  test("folding handles uppercase ASCII 'I' deterministically under the default platform locale") {
    // Locale-switching Turkish dotless-i coverage lives in `NameIndexLocaleJvmSuite` under `src-jvm`,
    // where `Locale.setDefault` is available and synchronized.
    assertEquals(NameIndex.fold("INVENTORY"), "inventory")
    assertEquals(NameIndex.of(List("INVENTORY")).search("inv", SearchMode.Plain), List("INVENTORY"))
  }

  test("a supplementary capital letter matches its lowercase form") {
    val capital = new String(Character.toChars(0x10400))
    val small = new String(Character.toChars(0x10428))
    val name = s"topic-$capital"

    assertEquals(NameIndex.fold(capital), small)
    assertEquals(NameIndex.of(List(name)).search(small, SearchMode.Plain), List(name))
    assertEquals(NameIndex.takePlain(List(name), small, 5)(identity), List(name))
  }

  test("fold returns the original string reference when already lowercase BMP") {
    List("", "orders", "orders-retry", "__consumer_offsets", "topic_01.v2").foreach { raw =>
      assert(NameIndex.fold(raw) eq raw, s"expected zero-copy fold for '$raw'")
    }
    assertEquals(NameIndex.fold("orders-RETRY"), "orders-retry")
    assertEquals(NameIndex.fold("ORDERS"), "orders")
  }

  property("ftsRankingMatchesNaiveScoreOrderingExactly") {
    val edgeNameGen = Gen.oneOf(
      nameGen,
      Gen.const("a"),
      Gen.const("ab"),
      Gen.const("aaaa"),
      Gen.const("aaab"),
      Gen.const("orders-orders")
    )
    val edgeNamesGen = Gen.listOf(edgeNameGen)
    val ftsQueryGen = Gen.oneOf(
      nameGen.filter(_.length >= NameIndex.NGram).map(_.take(8)),
      Gen.const("aaa"),
      Gen.const("aaaa"),
      Gen.const("ord"),
      Gen.const("odrers")
    )

    forAll(edgeNamesGen, ftsQueryGen) { (names: List[String], query: String) =>
      val actual = NameIndex.of(names).search(query, SearchMode.Fts)
      val expected = names.zipWithIndex
        .map((name, idx) => (name, idx, NameIndex.score(name, query)))
        .filter(_._3 > 0.0)
        .sortBy(row => (-row._3, row._2))
        .map(_._1)
      assertEquals(actual, expected)
    }
  }

  test("ftsHandlesSingleTrigramSparseAndDensePostingPathsWithStableTies") {
    val names =
      (1 to 100).toList.map(i => f"topic-$i%03d-common") ++
        List("rare-alpha-01", "rare-beta-02", "rare-alpha-03")
    val index = NameIndex.of(names)

    // Single trigram query (lists.length == 1)
    assertEquals(index.search("rar", SearchMode.Fts), List("rare-alpha-01", "rare-beta-02", "rare-alpha-03"))

    // Sparse multi-trigram query (packSparse path)
    assertEquals(
      index.search("rare-alpha", SearchMode.Fts),
      List("rare-alpha-01", "rare-alpha-03", "rare-beta-02")
    )

    // Dense multi-trigram query (packDense path)
    val dense = index.search("common", SearchMode.Fts)
    assertEquals(dense, (1 to 100).toList.map(i => f"topic-$i%03d-common"))

    // Query with zero matching trigrams
    assertEquals(index.search("zzzzzz", SearchMode.Fts), Nil)
  }

  property("takePlainMatchesIndexPlainSearchTakenToLimit") {
    forAll(namesGen, queryGen, Gen.chooseNum(-1, 20)) { (names: List[String], query: String, limit: Int) =>
      val expected = NameIndex.of(names).search(query, SearchMode.Plain).take(limit)
      assertEquals(NameIndex.takePlain(names, query, limit)(identity), expected)
    }
  }

  test("takePlainStopsScanningOnceLimitMatchesAreFound") {
    val visited = new java.util.concurrent.atomic.AtomicInteger(0)
    val items = Iterator.from(1).map { i =>
      val _ = visited.incrementAndGet()
      (i, if i % 2 == 0 then s"orders-$i" else s"payments-$i")
    }

    val hits = NameIndex.takePlain(items, "ORDERS", 3)(_._2)
    assertEquals(hits.map(_._1), List(2, 4, 6))
    assertEquals(visited.get(), 6, "takePlain must stop scanning as soon as limit matches are collected")

    val zeroVisited = new java.util.concurrent.atomic.AtomicInteger(0)
    val zeroItems = Iterator.from(1).map { i =>
      val _ = zeroVisited.incrementAndGet()
      s"orders-$i"
    }
    assertEquals(NameIndex.takePlain(zeroItems, "orders", 0)(identity), Nil)
    assertEquals(zeroVisited.get(), 0)
  }

  // -------------------------------------------------------------------------------------------
  // Scoring
  // -------------------------------------------------------------------------------------------

  property("scoreIsBoundedToZeroOne") {
    forAll(nameGen, queryGen) { (name: String, query: String) =>
      val value = NameIndex.score(name, query)
      assert(value >= 0.0 && value <= 1.0, s"score($name, $query) = $value")
    }
  }

  test("aNameThatContainsTheQueryScoresOne") {
    assertEqualsDouble(NameIndex.score("orders-retry", "orders"), 1.0, 0.0)
    assertEqualsDouble(NameIndex.score("orders", "payments"), 0.0, 0.0)
  }

  test("aPartialMatchScoresBetween") {
    val partial = NameIndex.score("orders", "odrers")
    assert(partial > 0.0 && partial < 1.0, s"expected a partial score, got $partial")
  }

  test("aShortQueryScoresAsASubstringTest") {
    assertEqualsDouble(NameIndex.score("orders", "or"), 1.0, 0.0)
    assertEqualsDouble(NameIndex.score("orders", "zq"), 0.0, 0.0)
  }

  // -------------------------------------------------------------------------------------------
  // Budget
  // -------------------------------------------------------------------------------------------

  test("buildingTenThousandNamesIsUnderTheBudget") {
    // The assertion is on completion and on the answer, never on a stopwatch reading: a clock
    // assertion on a shared CI machine is a flaky test that teaches nobody anything.
    val names = (1 to 10000).toList.map(i => f"topic-$i%05d-orders")
    val index = NameIndex.of(names)
    val plain = index.search("00042", SearchMode.Plain)
    val fts = index.search("orders", SearchMode.Fts)

    assertEquals(index.size, 10000)
    assertEquals(plain, List("topic-00042-orders"))
    assertEquals(fts.size, 10000)
  }

  property("fromVector matches NameIndex.of identically for Plain and Fts queries") {
    forAll(namesGen, queryGen) { (names: List[String], query: String) =>
      val fromList = NameIndex.of(names)
      val fromVec = NameIndex.fromVector(names.toVector)
      assertEquals(fromVec.size, fromList.size)
      assertEquals(fromVec.search(query, SearchMode.Plain), fromList.search(query, SearchMode.Plain))
      assertEquals(fromVec.search(query, SearchMode.Fts), fromList.search(query, SearchMode.Fts))
    }
  }

  test("repeated trigrams in a single document deduplicate properly across sparse and dense ranking") {
    val names = Vector("aaaaaa", "aaabbb", "bbbccc", "foo-foo-foo", "foo-bar")
    val index = NameIndex.fromVector(names)

    assertEquals(index.search("aaa", SearchMode.Fts), List("aaaaaa", "aaabbb"))
    assertEquals(index.search("foo-foo", SearchMode.Fts), List("foo-foo-foo", "foo-bar"))
    assertEquals(index.search("", SearchMode.Plain), names.toList)
    assertEquals(index.search("", SearchMode.Fts), names.toList)
  }

  /** Locale-independent lowercasing, per code point, so the oracle does not copy a UTF-16 fold. */
  private def lower(raw: String): String = {
    val builder = new StringBuilder(raw.length)

    @annotation.tailrec
    def appendAt(index: Int): String =
      if index >= raw.length then builder.result()
      else {
        val codePoint = raw.codePointAt(index)
        builder.append(new String(Character.toChars(Character.toLowerCase(codePoint)))): Unit
        appendAt(index + Character.charCount(codePoint))
      }

    appendAt(0)
  }
}
