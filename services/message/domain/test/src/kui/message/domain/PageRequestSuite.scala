package kui.message.domain

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.browse.IsolationLevel
import kui.kernel.error.ErrorCode
import kui.kernel.serde.SerdeName
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}

/** What a table-view page request accepts, defaults, clamps, and refuses. */
final class PageRequestSuite extends ScalaCheckSuite {

  private val cluster = ClusterId.unsafe("local")
  private val topic = TopicName.unsafe("orders")
  private val limits = BrowseLimits.Default

  private val pageWindowGen: Gen[PageWindow] =
    Gen.oneOf(
      Gen.const(PageWindow.Everything),
      for {
        from <- Gen.option(MessageGenerators.instant)
        to <- Gen.option(MessageGenerators.instant)
      } yield PageWindow.Between(from, to),
      MessageGenerators.offset.map(PageWindow.FromOffset.apply)
    )

  private def build(
      page: Option[Int] = None,
      pageSizePerPartition: Option[Int] = None,
      partitions: Option[Set[PartitionId]] = None,
      window: PageWindow = PageWindow.Everything,
      isolation: Option[IsolationLevel] = None,
      keySerde: Option[SerdeName] = None,
      valueSerde: Option[SerdeName] = None,
      limits: BrowseLimits = limits
  ) =
    PageRequest.of(
      cluster = cluster,
      topic = topic,
      page = page,
      pageSizePerPartition = pageSizePerPartition,
      partitions = partitions,
      window = window,
      isolation = isolation,
      keySerde = keySerde,
      valueSerde = valueSerde,
      limits = limits
    )

  test("omittedPageDefaultsToOneAndIsolationDefaultsToReadUncommitted") {
    val result = build()
    result match {
      case Right(request) =>
        assertEquals(request.cluster, cluster)
        assertEquals(request.topic, topic)
        assertEquals(request.page, 1)
        assertEquals(request.pageSizePerPartition, limits.default)
        assertEquals(request.partitions, None)
        assertEquals(request.window, PageWindow.Everything)
        assertEquals(request.isolation, IsolationLevel.Default)
        assertEquals(request.isolation, IsolationLevel.ReadUncommitted)
        assertEquals(request.keySerde, None)
        assertEquals(request.valueSerde, None)
      case Left(error) => fail(s"expected valid default PageRequest, got $error")
    }
  }

  property("anyNonPositivePageIsRefusedWithValidationErrorNamingPage") {
    val nonPositive =
      Gen.oneOf(Gen.const(0), Gen.const(-1), Gen.const(Int.MinValue), Gen.chooseNum(Int.MinValue, 0))
    forAll(nonPositive) { badPage =>
      build(page = Some(badPage)) match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation)
          assertEquals(error.details.flatMap(_.field), List("page"))
        case Right(request) => fail(s"expected non-positive page $badPage to be refused, got $request")
      }
    }
  }

  property("anyPositivePageIsAcceptedUnchanged") {
    forAll(Gen.chooseNum(1, Int.MaxValue)) { validPage =>
      build(page = Some(validPage)) match {
        case Right(request) => assertEquals(request.page, validPage)
        case Left(error) => fail(s"expected positive page $validPage to be accepted, got $error")
      }
    }
  }

  test("emptyPartitionSubsetIsRefusedWithValidationErrorNamingPartitions") {
    build(partitions = Some(Set.empty)) match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.flatMap(_.field), List("partitions"))
      case Right(request) => fail(s"expected empty partition subset to be refused, got $request")
    }
  }

  property("nonEmptyPartitionSubsetIsPreservedInSortedOrder") {
    forAll(Gen.nonEmptyListOf(MessageGenerators.partitionId).map(_.toSet)) { subset =>
      build(partitions = Some(subset)) match {
        case Right(request) =>
          val chosen = request.partitions.getOrElse(fail("expected Some(NonEmptySet)"))
          assertEquals(chosen.toSortedSet.toSet, subset)
          assertEquals(chosen.toSortedSet.toList.map(_.value), subset.toList.map(_.value).sorted)
        case Left(error) => fail(s"expected non-empty partition subset to be accepted, got $error")
      }
    }
  }

  property("pageSizePerPartitionClampsIntoLimitsBoundsLikeBrowseRequest") {
    forAll(
      Gen.option(Gen.chooseNum(Int.MinValue, Int.MaxValue)),
      Gen.chooseNum(1, 500),
      Gen.chooseNum(1, 500)
    ) { (asked, a, b) =>
      val low = math.min(a, b)
      val high = math.max(a, b)
      val customLimits = BrowseLimits(default = low, max = high)
      build(pageSizePerPartition = asked, limits = customLimits) match {
        case Right(request) =>
          assertEquals(request.pageSizePerPartition, BrowseRequest.clamp(asked, customLimits))
          assert(request.pageSizePerPartition >= 1 && request.pageSizePerPartition <= high)
          asked match {
            case Some(n) if n > 0 => assertEquals(request.pageSizePerPartition, math.min(n, high))
            case _ => assertEquals(request.pageSizePerPartition, low)
          }
        case Left(error) => fail(s"pageSizePerPartition must clamp, never fail: $error")
      }
    }
  }

  property("pageWindowIsolationAndSerdesArePreservedVerbatim") {
    forAll(
      pageWindowGen,
      Gen.option(Gen.oneOf(IsolationLevel.All)),
      Gen.option(MessageGenerators.serdeName),
      Gen.option(MessageGenerators.serdeName)
    ) { (window, isolation, keySerde, valueSerde) =>
      build(
        window = window,
        isolation = isolation,
        keySerde = keySerde,
        valueSerde = valueSerde
      ) match {
        case Right(request) =>
          assertEquals(request.window, window)
          assertEquals(request.isolation, isolation.getOrElse(IsolationLevel.Default))
          assertEquals(request.keySerde, keySerde)
          assertEquals(request.valueSerde, valueSerde)
        case Left(error) => fail(s"expected valid PageRequest, got $error")
      }
    }
  }

  test("pageWindowVariantsHaveValueEquality") {
    val t1 = java.time.Instant.parse("2026-09-01T00:00:00Z")
    val t2 = java.time.Instant.parse("2026-09-01T01:00:00Z")
    assertEquals(PageWindow.Everything, PageWindow.Everything)
    assertEquals(PageWindow.Between(Some(t1), Some(t2)), PageWindow.Between(Some(t1), Some(t2)))
    assertNotEquals(PageWindow.Between(Some(t1), None), PageWindow.Between(None, Some(t1)))
    assertEquals(PageWindow.FromOffset(Offset.unsafe(42L)), PageWindow.FromOffset(Offset.unsafe(42L)))
    assertNotEquals(PageWindow.FromOffset(Offset.unsafe(42L)), PageWindow.FromOffset(Offset.unsafe(43L)))
  }
}
