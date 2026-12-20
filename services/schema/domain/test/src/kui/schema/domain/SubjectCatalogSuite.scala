package kui.schema.domain

import java.util.Locale

import munit.{FunSuite, ScalaCheckSuite}
import org.scalacheck.{Gen, Prop}

import kui.kernel.{PageRequest, PageSize, PositiveInt, SortOrder, Subject, ValidationError}

/** The paging arithmetic and the version selector, which are the two places in this service where a wrong
  * answer reaches a screen without anything failing.
  */
final class SubjectCatalogSuite extends ScalaCheckSuite {

  private def subjects(names: String*): List[Subject] = names.toList.map(Subject.unsafe)

  private def request(page: Int, size: Int): PageRequest =
    PageRequest(PositiveInt.unsafe(page), PageSize.unsafe(size))

  private val genSubjectName: Gen[String] =
    for {
      prefix <- Gen.oneOf("orders", "payments", "shipments", "users", "audit", "ORDERS", "Invoice")
      mid <- Gen.chooseNum(0, 99)
      suffix <- Gen.oneOf("-key", "-value", ".v1-value", "")
    } yield s"$prefix-$mid$suffix"

  private val genSubjects: Gen[List[Subject]] =
    Gen
      .listOfN(25, genSubjectName)
      .flatMap(xs => Gen.chooseNum(0, xs.size).map(xs.take))
      .map(_.map(Subject.unsafe))

  private val genSearch: Gen[Option[String]] =
    Gen.frequency(
      3 -> Gen.const(None),
      1 -> Gen.const(Some("   ")),
      4 -> Gen.oneOf("orders", "PAYMENTS", "  invoice ", "key", "value", "9", "missing-needle").map(Some(_))
    )

  private val genOrder: Gen[SortOrder] = Gen.oneOf(SortOrder.Asc, SortOrder.Desc)

  private val genPageRequest: Gen[PageRequest] =
    for {
      p <- Gen.chooseNum(1, 10)
      s <- Gen.chooseNum(1, 12)
    } yield request(p, s)

  test("the total is counted after the search, not before it") {
    val all = subjects("orders-key", "orders-value", "payments-value", "shipments-value")
    val page = SubjectCatalog.page(all, SubjectQuery(Some("orders"), SortOrder.Asc, request(1, 25)))

    assertEquals(page.items, subjects("orders-key", "orders-value"))
    // Counting before filtering is the reference product's defect: it reports four, the screen offers a
    // second page, and the second page is empty.
    assertEquals(page.totalItems, Some(2L))
  }

  test("the search is case-insensitive and is a substring, not a prefix") {
    val all = subjects("prod.orders-value", "ORDERS-key")
    val page = SubjectCatalog.page(all, SubjectQuery(Some("Orders"), SortOrder.Asc, request(1, 25)))

    assertEquals(page.items.map(_.value).toSet, Set("prod.orders-value", "ORDERS-key"))
  }

  test("subject search is independent of the default locale") {
    val previousLocale = Locale.getDefault
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"))
      val page =
        SubjectCatalog.page(subjects("invoice-value"), SubjectQuery(Some("I"), SortOrder.Asc, request(1, 25)))
      assertEquals(page.items, subjects("invoice-value"))
    } finally Locale.setDefault(previousLocale)
  }

  test("a blank search is no search at all") {
    val all = subjects("a", "b")
    val page = SubjectCatalog.page(all, SubjectQuery(Some("   "), SortOrder.Asc, request(1, 25)))

    assertEquals(page.items, all)
  }

  test("descending order reverses the names and keeps the count") {
    val page = SubjectCatalog.page(subjects("a", "b", "c"), SubjectQuery(None, SortOrder.Desc, request(1, 2)))

    assertEquals(page.items, subjects("c", "b"))
    assertEquals(page.totalItems, Some(3L))
  }

  test("countOnly returns empty items, pageSize 0, and exact filtered total without sorting") {
    val all = subjects("orders-value", "payments-value", "ORDERS-key", "shipments-value")

    val unfiltered = SubjectCatalog.page(
      all,
      SubjectQuery(None, SortOrder.Desc, request(3, 25), countOnly = true)
    )
    assertEquals(unfiltered.items, Nil)
    assertEquals(unfiltered.page, 3)
    assertEquals(unfiltered.pageSize, 0)
    assertEquals(unfiltered.totalItems, Some(4L))
    assertEquals(unfiltered.nextPageToken, None)

    val filtered = SubjectCatalog.page(
      all,
      SubjectQuery(Some("  orders  "), SortOrder.Asc, request(2, 10), countOnly = true)
    )
    assertEquals(filtered.items, Nil)
    assertEquals(filtered.page, 2)
    assertEquals(filtered.pageSize, 0)
    assertEquals(filtered.totalItems, Some(2L))
    assertEquals(filtered.nextPageToken, None)

    val previousLocale = Locale.getDefault
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"))
      val localeSafe = SubjectCatalog.page(
        subjects("invoice-value", "other"),
        SubjectQuery(Some("I"), SortOrder.Desc, request(1, 25), countOnly = true)
      )
      assertEquals(localeSafe.totalItems, Some(1L))
      assertEquals(localeSafe.items, Nil)
      assertEquals(localeSafe.pageSize, 0)
    } finally Locale.setDefault(previousLocale)
  }

  test("a page past the end is empty rather than an error") {
    val page = SubjectCatalog.page(subjects("a", "b"), SubjectQuery(None, SortOrder.Asc, request(9, 25)))

    assertEquals(page.items, Nil)
    assertEquals(page.totalItems, Some(2L))
  }

  test("the default subject convention is the topic, a dash, and key or value") {
    assertEquals(SubjectCatalog.subjectFor("orders", SubjectTarget.Key).value, "orders-key")
    assertEquals(SubjectCatalog.subjectFor("orders", SubjectTarget.Value).value, "orders-value")
  }

  property("SubjectCatalog.page preserves filtered total, sort order, bounds, and page partition invariants") {
    Prop.forAll(genSubjects, genSearch, genOrder, genPageRequest) { (all, search, order, pageReq) =>
      val query = SubjectQuery(search, order, pageReq, countOnly = false)
      val paged = SubjectCatalog.page(all, query)
      val counted = SubjectCatalog.page(all, query.copy(countOnly = true))

      val needle = search.map(_.trim).filter(_.nonEmpty).map(_.toLowerCase(Locale.ROOT))
      val expectedFiltered = needle match {
        case None => all
        case Some(lowered) => all.filter(_.value.toLowerCase(Locale.ROOT).contains(lowered))
      }
      val expectedSorted = order match {
        case SortOrder.Asc => expectedFiltered.sortBy(_.value)
        case SortOrder.Desc => expectedFiltered.sortBy(_.value)(using Ordering.String.reverse)
      }

      val pageSize = pageReq.pageSize.value
      val totalPages = math.max(1, (expectedSorted.size + pageSize - 1) / pageSize)
      val stitched =
        (1 to totalPages).toList.flatMap(p =>
          SubjectCatalog.page(all, SubjectQuery(search, order, request(p, pageSize))).items
        )

      val orderedItems =
        paged.items.zip(paged.items.drop(1)).forall { case (a, b) =>
          order match {
            case SortOrder.Asc => a.value <= b.value
            case SortOrder.Desc => a.value >= b.value
          }
        }

      assertEquals(paged.totalItems, Some(expectedFiltered.size.toLong))
      assertEquals(counted.totalItems, Some(expectedFiltered.size.toLong))
      assertEquals(counted.items, Nil)
      assertEquals(counted.pageSize, 0)
      assertEquals(counted.nextPageToken, None)
      assert(paged.items.size <= pageSize)
      assert(orderedItems)
      assertEquals(stitched, expectedSorted)
    }
  }
}

/** `latest` is not a number, and a typo is not `latest`. */
final class VersionSelectorSuite extends ScalaCheckSuite {

  private val genSchemaVersion: Gen[SchemaVersion] =
    Gen.chooseNum(1, Int.MaxValue).map(SchemaVersion.unsafe)

  private val genVersionSelector: Gen[VersionSelector] =
    Gen.frequency(
      1 -> Gen.const(VersionSelector.Latest),
      4 -> genSchemaVersion.map(VersionSelector.Numbered.apply)
    )

  test("'latest' parses to the selector the registry spells the same way") {
    assertEquals(VersionSelector.parse("latest"), Right(VersionSelector.Latest))
    assertEquals(VersionSelector.Latest.path, "latest")
  }

  test("a version number parses and renders as itself") {
    assertEquals(VersionSelector.parse("3").map(_.path), Right("3"))
  }

  test("a typo is refused rather than silently treated as latest") {
    // This is the whole reason the type exists. A fall-back to `latest` would show an operator the wrong
    // schema with nothing anywhere saying so.
    assert(VersionSelector.parse("latset").isLeft)
    assert(VersionSelector.parse("").isLeft)
  }

  test("version 0 and -1 are refused; -1 is the registry's own spelling of latest") {
    assert(VersionSelector.parse("0").isLeft)
    assert(VersionSelector.parse("-1").isLeft)
  }

  property("SchemaVersion.from accepts strictly positive integers and rejects <= 0") {
    Prop.forAll(Gen.chooseNum(Int.MinValue, Int.MaxValue)) { raw =>
      SchemaVersion.from(raw) match {
        case Right(version) =>
          assert(raw >= 1)
          assertEquals(version.value, raw)
        case Left(error: ValidationError.Range) =>
          assert(raw <= 0)
          assertEquals(error.field, "version")
        case Left(other) =>
          fail(s"expected Range validation error, got $other")
      }
    }
  }

  property("SchemaVersion Ordering obeys reflexivity, antisymmetry, transitivity, and Int consistency") {
    val ord = summon[Ordering[SchemaVersion]]
    Prop.forAll(genSchemaVersion, genSchemaVersion, genSchemaVersion) { (a, b, c) =>
      assertEquals(ord.compare(a, a), 0)
      assertEquals(math.signum(ord.compare(a, b)), -math.signum(ord.compare(b, a)))
      assertEquals(math.signum(ord.compare(a, b)), math.signum(a.value.compare(b.value)))
      if ord.compare(a, b) <= 0 && ord.compare(b, c) <= 0 then assert(ord.compare(a, c) <= 0)
    }
  }

  property("VersionSelector.parse and path round-trip for every selector") {
    Prop.forAll(genVersionSelector) { selector =>
      assertEquals(VersionSelector.parse(selector.path), Right(selector))
      assertEquals(VersionSelector.parse(s"  ${selector.path}  "), Right(selector))
    }
  }

  property("VersionSelector.parse rejects all non-positive integers") {
    Prop.forAll(Gen.chooseNum(Int.MinValue, 0)) { n =>
      assert(VersionSelector.parse(n.toString).isLeft)
    }
  }
}

/** The registry omits `schemaType` when it means Avro, and may send a word KUI has never heard of. */
final class SchemaFormatSuite extends FunSuite {

  test("an absent or empty schema type means Avro") {
    assertEquals(SchemaFormat.fromRegistry(None), SchemaFormat.Avro)
    assertEquals(SchemaFormat.fromRegistry(Some("")), SchemaFormat.Avro)
    assertEquals(SchemaFormat.fromRegistry(Some("avro")), SchemaFormat.Avro)
  }

  test("an unknown type keeps the registry's word instead of failing") {
    val format = SchemaFormat.fromRegistry(Some("THRIFT"))

    assertEquals(format.label, "THRIFT")
    assertEquals(format.isKnown, false)
  }

  test("schema type normalization is independent of the default locale") {
    val previousLocale = Locale.getDefault
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"))
      assertEquals(SchemaFormat.fromRegistry(Some("thrift")).label, "THRIFT")
    } finally Locale.setDefault(previousLocale)
  }
}

/** The seven levels' wire spellings are the registry's and must survive a rename of the case. */
final class CompatibilityLevelSuite extends ScalaCheckSuite {

  private val genLevel: Gen[CompatibilityLevel] = Gen.oneOf(CompatibilityLevel.values.toIndexedSeq)

  test("every level round-trips through its wire spelling") {
    CompatibilityLevel.values.foreach(level =>
      assertEquals(CompatibilityLevel.fromWire(level.wire), Some(level))
    )
  }

  test("the transitive levels are spelled with an underscore, as the registry spells them") {
    assertEquals(CompatibilityLevel.BackwardTransitive.wire, "BACKWARD_TRANSITIVE")
    assertEquals(CompatibilityLevel.FullTransitive.wire, "FULL_TRANSITIVE")
  }

  test("an unknown level is not guessed at") {
    assertEquals(CompatibilityLevel.fromWire("BAKCWARD"), None)
  }

  test("compatibility parsing is independent of the default locale") {
    val previousLocale = Locale.getDefault
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"))
      assertEquals(
        CompatibilityLevel.fromWire("full_transitive"),
        Some(CompatibilityLevel.FullTransitive)
      )
    } finally Locale.setDefault(previousLocale)
  }

  property("CompatibilityLevel.fromWire round-trips canonical, lower-case, and whitespace-padded spellings") {
    Prop.forAll(genLevel, Gen.chooseNum(0, 3), Gen.chooseNum(0, 3)) { (level, lead, trail) =>
      val padL = " " * lead
      val padR = " " * trail
      assertEquals(CompatibilityLevel.fromWire(s"$padL${level.wire}$padR"), Some(level))
      assertEquals(
        CompatibilityLevel.fromWire(s"$padL${level.wire.toLowerCase(Locale.ROOT)}$padR"),
        Some(level)
      )
    }
  }

  property("CompatibilityLevel.fromWire returns None for strings outside the 7 wire spellings") {
    val known = CompatibilityLevel.values.map(_.wire).toSet
    Prop.forAll(Gen.asciiPrintableStr) { raw =>
      val normalized = raw.trim.toUpperCase(Locale.ROOT)
      if !known.contains(normalized) then assertEquals(CompatibilityLevel.fromWire(raw), None)
    }
  }
}
