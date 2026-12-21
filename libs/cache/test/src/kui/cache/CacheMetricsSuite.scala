package kui.cache

import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.syntax.all.*
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.data.MetricData
import org.typelevel.otel4s.metrics.KuiTestFailingCounterMeter
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit

import kui.kernel.ClusterId
import kui.observability.MetricNames
import kui.testkit.KuiIOSuite

/** Behavioral coverage of [[CacheMetrics.otel4s]], [[CacheMetrics.bind]], [[CacheMetrics.bestEffort]], and
  * [[CacheMetrics.noop]].
  */
final class CacheMetricsSuite extends KuiIOSuite {

  private val CacheKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Cache)
  private val ClusterKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Cluster)
  private val OutcomeKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Outcome)

  private val prodEu: ClusterId = ClusterId.unsafe("prod-eu")
  private val stagingUs: ClusterId = ClusterId.unsafe("staging-us")

  private def longSumPoints(metrics: List[MetricData], name: String) =
    metrics
      .filter(_.getName == name)
      .flatMap(_.getLongSumData.getPoints.asScala.toList)

  private def keyedCounts(metrics: List[MetricData], name: String): Map[(String, String, String), Long] =
    longSumPoints(metrics, name).map { point =>
      val attrs = point.getAttributes
      (attrs.get(CacheKey), attrs.get(ClusterKey), attrs.get(OutcomeKey)) -> point.getValue
    }.toMap

  test("otel4s records hits (fresh/stale) and misses (fresh/refresh_failed) with cache, cluster, outcome") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.cache")
        metrics <- CacheMetrics.otel4s[IO](meter)
        _ <- metrics.hit("topics.list", prodEu)
        _ <- metrics.hit("topics.list", prodEu)
        _ <- metrics.staleRead("topics.list", prodEu)
        _ <- metrics.miss("topics.list", prodEu)
        _ <- metrics.refreshFailed("topics.list", prodEu)
        _ <- metrics.refreshFailed("topics.list", prodEu)
        _ <- metrics.hit("schemas", stagingUs)
        _ <- metrics.miss("schemas", stagingUs)
        collected <- testkit.collectMetrics
      } yield {
        assertEquals(
          keyedCounts(collected, MetricNames.CacheHits),
          Map(
            ("topics.list", prodEu.value, "fresh") -> 2L,
            ("topics.list", prodEu.value, "stale") -> 1L,
            ("schemas", stagingUs.value, "fresh") -> 1L
          )
        )
        assertEquals(
          keyedCounts(collected, MetricNames.CacheMisses),
          Map(
            ("topics.list", prodEu.value, "fresh") -> 1L,
            ("topics.list", prodEu.value, "refresh_failed") -> 2L,
            ("schemas", stagingUs.value, "fresh") -> 1L
          )
        )
      }
    }
  }

  test("bind emits identical pre-bound OTel metrics for direct and bestEffort-wrapped otel4s instances") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.cache")
        otel <- CacheMetrics.otel4s[IO](meter)
        directBound = CacheMetrics.bind(otel, "filter.programs", prodEu)
        wrappedBound = CacheMetrics.bind(CacheMetrics.bestEffort(otel), "filter.programs", prodEu)
        _ <- directBound.hit
        _ <- directBound.staleRead
        _ <- directBound.miss
        _ <- directBound.refreshFailed
        _ <- wrappedBound.hit
        _ <- wrappedBound.staleRead
        _ <- wrappedBound.staleRead
        _ <- wrappedBound.miss
        _ <- wrappedBound.refreshFailed
        collected <- testkit.collectMetrics
      } yield {
        assertEquals(
          keyedCounts(collected, MetricNames.CacheHits),
          Map(
            ("filter.programs", prodEu.value, "fresh") -> 2L,
            ("filter.programs", prodEu.value, "stale") -> 3L
          )
        )
        assertEquals(
          keyedCounts(collected, MetricNames.CacheMisses),
          Map(
            ("filter.programs", prodEu.value, "fresh") -> 2L,
            ("filter.programs", prodEu.value, "refresh_failed") -> 2L
          )
        )
      }
    }
  }

  test("bestEffort is idempotent and swallows telemetry errors on direct and bound calls") {
    val noop = CacheMetrics.noop[IO]
    assert(CacheMetrics.bestEffort(noop) eq noop, "bestEffort(noop) must return noop without wrapping")

    val failing = new CacheMetrics[IO] {
      def hit(cache: String, cluster: ClusterId): IO[Unit] = IO.raiseError(new RuntimeException("hit boom"))
      def miss(cache: String, cluster: ClusterId): IO[Unit] = IO.raiseError(new RuntimeException("miss boom"))
      def staleRead(cache: String, cluster: ClusterId): IO[Unit] =
        IO.raiseError(new RuntimeException("stale boom"))
      def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] =
        IO.raiseError(new RuntimeException("refresh boom"))
    }

    val safe = CacheMetrics.bestEffort(failing)
    assert(
      CacheMetrics.bestEffort(safe) eq safe,
      "bestEffort(bestEffort(m)) must return the existing wrapper without double-wrapping"
    )

    val boundCustom = CacheMetrics.bind(failing, "custom", prodEu)
    val boundNoop = CacheMetrics.bind(noop, "noop", prodEu)

    for {
      _ <- safe.hit("c", prodEu)
      _ <- safe.miss("c", prodEu)
      _ <- safe.staleRead("c", prodEu)
      _ <- safe.refreshFailed("c", prodEu)
      _ <- boundCustom.hit
      _ <- boundCustom.miss
      _ <- boundCustom.staleRead
      _ <- boundCustom.refreshFailed
      _ <- boundNoop.hit
      _ <- boundNoop.miss
      _ <- boundNoop.staleRead
      _ <- boundNoop.refreshFailed
    } yield ()
  }

  test("bestEffort and direct bind isolate synchronous throws on custom CacheMetrics implementations") {
    val calls = new AtomicInteger(0)
    val syncThrowing = new CacheMetrics[IO] {
      def hit(cache: String, cluster: ClusterId): IO[Unit] = {
        val _ = calls.incrementAndGet()
        throw new IllegalStateException("sync hit")
      }
      def miss(cache: String, cluster: ClusterId): IO[Unit] = {
        val _ = calls.incrementAndGet()
        throw new IllegalStateException("sync miss")
      }
      def staleRead(cache: String, cluster: ClusterId): IO[Unit] = {
        val _ = calls.incrementAndGet()
        throw new IllegalStateException("sync stale")
      }
      def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] = {
        val _ = calls.incrementAndGet()
        throw new IllegalStateException("sync refreshFailed")
      }
    }

    val safe = CacheMetrics.bestEffort(syncThrowing)
    val boundDirect = CacheMetrics.bind(syncThrowing, "custom", prodEu)
    val boundSafe = CacheMetrics.bind(safe, "custom", prodEu)

    for {
      _ <- IO(assertEquals(calls.get(), 0, "bind must not eagerly invoke custom CacheMetrics"))
      _ <- safe.hit("c", prodEu)
      _ <- safe.miss("c", prodEu)
      _ <- safe.staleRead("c", prodEu)
      _ <- safe.refreshFailed("c", prodEu)
      _ <- boundDirect.hit
      _ <- boundDirect.miss
      _ <- boundDirect.staleRead
      _ <- boundDirect.refreshFailed
      _ <- boundSafe.hit
      _ <- boundSafe.miss
      _ <- boundSafe.staleRead
      _ <- boundSafe.refreshFailed
      _ <- IO(assertEquals(calls.get(), 12))
    } yield ()
  }

  test("otel4s bind defers Counter.inc lazily and isolates both raised errors and synchronous throws") {
    List(
      "raised" -> (() => IO.raiseError[Unit](new RuntimeException("otel raised"))),
      "sync-throw" -> (() => throw new IllegalStateException("otel sync throw"))
    ).traverse_ { case (label, failEffect) =>
      val calls = new AtomicInteger(0)
      val meter = KuiTestFailingCounterMeter {
        val _ = calls.incrementAndGet()
        failEffect()
      }

      for {
        otel <- CacheMetrics.otel4s[IO](meter)
        // Binding must not invoke Counter.inc eagerly during resource acquisition.
        directBound = CacheMetrics.bind(otel, "topics.list", prodEu)
        wrappedBound = CacheMetrics.bind(CacheMetrics.bestEffort(otel), "topics.list", prodEu)
        _ <- IO(assertEquals(calls.get(), 0, s"bind eagerly evaluated Counter.inc ($label)"))
        _ <- directBound.hit
        _ <- directBound.miss
        _ <- directBound.staleRead
        _ <- directBound.refreshFailed
        _ <- wrappedBound.hit
        _ <- wrappedBound.miss
        _ <- wrappedBound.staleRead
        _ <- wrappedBound.refreshFailed
        _ <- IO(assertEquals(calls.get(), 8, s"expected 8 lazy Counter.inc invocations ($label)"))
      } yield ()
    }
  }
}
