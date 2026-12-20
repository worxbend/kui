package kui.topic.application

import java.time.Instant

import cats.effect.{Deferred, IO}
import org.scalacheck.Prop.forAll

import kui.cache.{Snapshot, SnapshotCell}
import kui.kernel.{ClusterId, PartitionId, TopicName}
import kui.testkit.KuiSuite
import kui.topic.domain.*

/** The detail page's use case: live when it can be, the snapshot when it must be, and never both silently. */
final class TopicDetailUseCaseSuite extends munit.CatsEffectSuite {

  import TopicGenerators.validPartition

  private val cluster: ClusterId = FakeTopicAdmin.cluster
  private val orders: TopicName = TopicName.unsafe("orders")
  private val at: Instant = Instant.parse("2026-09-04T10:00:00Z")

  private val live: TopicDetail =
    TopicDetail.of(
      orders,
      isInternal = false,
      List(validPartition(0, Some(1), List(1, 2), List(1, 2), earliest = Some(0L), latest = Some(10L)))
    )

  private val stale: TopicSummary = TopicSummary.of(orders, isInternal = false, Nil)

  /** A `TopicSnapshots` backed by whatever a test wants the cell to hold. */
  private def snapshotsOf(cell: Option[SnapshotCell[IO, TopicSnapshot]]): TopicSnapshots[IO] =
    new TopicSnapshots[IO] {
      def of(id: ClusterId): IO[Option[SnapshotCell[IO, TopicSnapshot]]] =
        IO.pure(if id == cluster then cell else None)
      def requestRefresh(id: ClusterId): IO[Boolean] = IO.pure(cell.isDefined)
    }

  private def holding(snapshot: Snapshot[TopicSnapshot]): SnapshotCell[IO, TopicSnapshot] =
    new SnapshotCell[IO, TopicSnapshot] {
      def get: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
      def refresh: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
      def invalidate: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
      def updates: fs2.Stream[IO, Snapshot[TopicSnapshot]] = fs2.Stream.emit(snapshot)
    }

  private val withStaleRow: SnapshotCell[IO, TopicSnapshot] =
    holding(Snapshot.online(TopicSnapshot.of(Vector(stale), at), at))

  /** An admin whose live read always fails the way an unreachable cluster does. */
  private val unreachable: TopicAdmin[IO] = new TopicAdmin[IO] {
    def scrape(id: ClusterId) = IO.pure(Left(TopicError.Unreachable("timed out", retryable = true)))
    def detail(id: ClusterId, topic: TopicName) =
      IO.pure(Left(TopicError.Unreachable("timed out", retryable = true)))
    def config(id: ClusterId, topic: TopicName) =
      IO.pure(Left(TopicError.Unreachable("timed out", retryable = true)))
  }

  test("aLiveReadIsReportedAsLive") {
    FakeTopicAdmin
      .of(List(live))
      .flatMap(admin =>
        TopicDetailUseCase.make[IO](admin, snapshotsOf(Some(withStaleRow))).detail(cluster, orders)
      )
      .map {
        case Right(Fresh.Live(detail)) => assertEquals(detail.partitions.size, 1)
        case other => fail(s"expected a live read, got $other")
      }
  }

  test("aFailedLiveReadFallsBackToTheSnapshotAndSaysSo") {
    val expected: TopicError.Unreachable = TopicError.Unreachable("timed out", retryable = true)
    TopicDetailUseCase.make[IO](unreachable, snapshotsOf(Some(withStaleRow))).detail(cluster, orders).map {
      case Right(fresh @ Fresh.FromSnapshot(detail, taken, reason)) =>
        assertEquals(detail.summary.name, orders)
        assertEquals(taken, at, "the badge shows when the data was seen, not when the request was made")
        assert(reason.contains("timed out"), s"the reason must survive to the screen: $reason")
        assertEquals(fresh.cause, Some(expected))
        assertEquals(fresh.retryable, Some(true))
      case other => fail(s"expected a snapshot fallback, got $other")
    }
  }

  test("snapshotFallbackPreservesTypedRetryableAndNonRetryableClassification") {
    val disconnect: TopicError.Unreachable = TopicError.Unreachable("Disconnect", retryable = true)
    val badConfig: TopicError.Unreachable = TopicError.Unreachable("Config", retryable = false)

    for {
      retryableResult <- TopicDetailUseCase
        .make[IO](failingWith(disconnect), snapshotsOf(Some(withStaleRow)))
        .detail(cluster, orders)
      permanentResult <- TopicDetailUseCase
        .make[IO](failingWith(badConfig), snapshotsOf(Some(withStaleRow)))
        .detail(cluster, orders)
    } yield {
      retryableResult match {
        case Right(fresh: Fresh.FromSnapshot[TopicDetail]) =>
          assertEquals(fresh.cause, Some(disconnect))
          assertEquals(fresh.retryable, Some(true))
          assertEquals(fresh.reason, disconnect.message)
        case other => fail(s"expected retryable snapshot fallback, got $other")
      }
      permanentResult match {
        case Right(fresh: Fresh.FromSnapshot[TopicDetail]) =>
          assertEquals(fresh.cause, Some(badConfig))
          assertEquals(fresh.retryable, Some(false))
          assertEquals(fresh.reason, badConfig.message)
        case other => fail(s"expected non-retryable snapshot fallback, got $other")
      }

      val legacy = Fresh.FromSnapshot(live, at, "rendered reason only")
      assertEquals(legacy.cause, None)
      assertEquals(legacy.retryable, None)
    }
  }

  test("aFailedLiveReadWithNoSnapshotIsAnError") {
    TopicDetailUseCase.make[IO](unreachable, snapshotsOf(None)).detail(cluster, orders).map { result =>
      assertEquals(result, Left(TopicError.Unreachable("timed out", retryable = true)))
    }
  }

  test("aFailedLiveReadWithAnEmptySnapshotIsAnError") {
    val loading = holding(Snapshot.initializing[TopicSnapshot])

    TopicDetailUseCase.make[IO](unreachable, snapshotsOf(Some(loading))).detail(cluster, orders).map { result =>
      assertEquals(result, Left(TopicError.Unreachable("timed out", retryable = true)))
    }
  }

  test("anUnknownTopicIsNotFoundEvenWhenTheSnapshotIsStale") {
    // A topic deleted since the last scrape must not be resurrected by its own fallback: the page would show
    // partitions for something that is gone, which is worse than a 404.
    FakeTopicAdmin
      .of(Nil)
      .flatMap(admin =>
        TopicDetailUseCase.make[IO](admin, snapshotsOf(Some(withStaleRow))).detail(cluster, orders)
      )
      .map(result => assertEquals(result, Left(TopicError.NotFound(orders))))
  }

  test("aTopicMissingFromTheFallbackSnapshotIsNotFound") {
    val empty = holding(Snapshot.online(TopicSnapshot.empty(at), at))

    TopicDetailUseCase.make[IO](unreachable, snapshotsOf(Some(empty))).detail(cluster, orders).map { result =>
      assertEquals(result, Left(TopicError.NotFound(orders)))
    }
  }

  test("anUnknownClusterIsClusterNotFound") {
    val elsewhere = ClusterId.unsafe("elsewhere")

    FakeTopicAdmin
      .of(List(live))
      .flatMap(admin => TopicDetailUseCase.make[IO](admin, snapshotsOf(None)).detail(elsewhere, orders))
      .map(result => assertEquals(result, Left(TopicError.ClusterNotFound(elsewhere))))
  }

  private def failingWith(error: TopicError): TopicAdmin[IO] = new TopicAdmin[IO] {
    def scrape(id: ClusterId) = IO.pure(Left(error))
    def detail(id: ClusterId, topic: TopicName) = IO.pure(Left(error))
    def config(id: ClusterId, topic: TopicName) = IO.pure(Left(error))
  }

  test("forbiddenIsDefinitiveAndDoesNotServeStaleSnapshotData") {
    val forbidden = TopicError.Forbidden("TopicAuthorization")

    TopicDetailUseCase
      .make[IO](failingWith(forbidden), snapshotsOf(Some(withStaleRow)))
      .detail(cluster, orders)
      .map(result => assertEquals(result, Left(forbidden)))
  }

  test("forbiddenIsDefinitiveAndDoesNotBecomeNotFoundForIncompleteOrAbsentTopic") {
    val forbidden = TopicError.Forbidden("TopicAuthorization")
    val incompleteSnapshot =
      holding(Snapshot.online(TopicSnapshot.of(Vector.empty, at, Map(orders -> "unreadable")), at))

    TopicDetailUseCase
      .make[IO](failingWith(forbidden), snapshotsOf(Some(incompleteSnapshot)))
      .detail(cluster, orders)
      .map(result => assertEquals(result, Left(forbidden)))
  }

  test("alreadyExistsAndRejectedAreDefinitiveWithoutSnapshotFallback") {
    val alreadyExists = TopicError.AlreadyExists(orders)
    val rejected = TopicError.Rejected("refused")

    for {
      first <- TopicDetailUseCase
        .make[IO](failingWith(alreadyExists), snapshotsOf(Some(withStaleRow)))
        .detail(cluster, orders)
      second <- TopicDetailUseCase
        .make[IO](failingWith(rejected), snapshotsOf(Some(withStaleRow)))
        .detail(cluster, orders)
    } yield {
      assertEquals(first, Left(alreadyExists))
      assertEquals(second, Left(rejected))
    }
  }

  test("anUnreachableLiveReadForATopicInSnapshotIncompleteSurfacesUnreachableNotNotFound") {
    val incompleteSnapshot =
      holding(Snapshot.online(TopicSnapshot.of(Vector.empty, at, Map(orders -> "unreadable")), at))

    TopicDetailUseCase
      .make[IO](unreachable, snapshotsOf(Some(incompleteSnapshot)))
      .detail(cluster, orders)
      .map(result => assertEquals(result, Left(TopicError.Unreachable("timed out", retryable = true))))
  }

  test("cancellingTheRequestCancelsTheAdminCall") {
    for {
      started <- Deferred[IO, Unit]
      finalised <- Deferred[IO, Unit]
      admin = new TopicAdmin[IO] {
        def scrape(id: ClusterId) = IO.pure(Right(ScrapeResult.empty))
        def detail(id: ClusterId, topic: TopicName) =
          started.complete(()).productR(IO.never).guarantee(finalised.complete(()).void)
        def config(id: ClusterId, topic: TopicName) = IO.never
      }
      fiber <- TopicDetailUseCase.make[IO](admin, snapshotsOf(None)).detail(cluster, orders).start
      _ <- started.get
      _ <- fiber.cancel
      _ <- finalised.get
    } yield ()
  }
}

/** The pure half, stated without an effect in the way. */
final class TopicDetailFreshnessSuite extends KuiSuite {

  import TopicGenerators.instant

  private val snapshot: TopicSnapshot = TopicSnapshot.empty(Instant.EPOCH)

  test("anInitialisingSnapshotIsNotAFallback") {
    assert(!TopicDetailUseCase.hasFallback(Snapshot.initializing[TopicSnapshot]))
  }

  property("aLoadedSnapshotIsAlwaysAFallback") {
    forAll(instant) { at =>
      assert(TopicDetailUseCase.hasFallback(Snapshot.online(snapshot, at)))
    }
  }

  test("partitionsAreOrderedByPartitionId") {
    val detail = TopicDetail.of(
      TopicName.unsafe("orders"),
      isInternal = false,
      List(2, 0, 1).map(id =>
        TopicGenerators.validPartition(id, Some(1), List(1), List(1), earliest = Some(0L), latest = Some(1L))
      )
    )

    assertEquals(detail.partitions.map(_.partition.value), List(0, 1, 2))
    assertEquals(detail.partitions.map(_.partition), List(0, 1, 2).map(PartitionId.unsafe))
  }

  test("Fresh.FromSnapshot equals, hashCode, and toString account for failure") {
    val scrapedAt = Instant.parse("2026-09-04T10:00:00Z")
    val retryable: TopicError.Unreachable = TopicError.Unreachable("Disconnect", retryable = true)
    val permanent: TopicError.Unreachable = TopicError.Unreachable("Disconnect", retryable = false)

    val a1 = Fresh.FromSnapshot.of("value", scrapedAt, retryable)
    val a2 = Fresh.FromSnapshot.of("value", scrapedAt, retryable)
    val b = Fresh.FromSnapshot.of("value", scrapedAt, permanent)
    val legacy = Fresh.FromSnapshot("value", scrapedAt, retryable.message)

    assertEquals(a1, a2)
    assertEquals(a1.hashCode, a2.hashCode)
    assertNotEquals(a1, b)
    assertNotEquals(a1, legacy)
    assertNotEquals(b, legacy)
    assert(a1.toString.contains("Unreachable(Disconnect,true)"), a1.toString)
    assert(b.toString.contains("Unreachable(Disconnect,false)"), b.toString)
    assert(legacy.toString.contains("None"), legacy.toString)
  }

  test("Fresh.Live and Fresh.FromSnapshot are covariant and support strict equality") {
    import scala.language.strictEquality

    val scrapedAt = Instant.parse("2026-09-04T10:00:00Z")
    val liveStr: Fresh.Live[String] = Fresh.Live("orders")
    val liveCharSeq: Fresh.Live[CharSequence] = liveStr
    val snapStr: Fresh.FromSnapshot[String] = Fresh.FromSnapshot("orders", scrapedAt, "timeout")
    val snapCharSeq: Fresh.FromSnapshot[CharSequence] = snapStr
    val asFreshLive: Fresh[String] = liveStr
    val asFreshSnap: Fresh[String] = snapStr

    assertEquals(liveCharSeq.value.toString, "orders")
    assertEquals(snapCharSeq.value.toString, "orders")
    assert(asFreshLive == Fresh.Live("orders"))
    assert(asFreshLive != asFreshSnap)
  }
}
