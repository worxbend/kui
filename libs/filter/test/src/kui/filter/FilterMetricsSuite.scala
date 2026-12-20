package kui.filter

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.data.MetricData
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit

import kui.observability.MetricNames
import kui.testkit.KuiIOSuite

/** Behavioral coverage of [[FilterMetrics.otel4s]] and [[FilterMetrics.noop]]. */
final class FilterMetricsSuite extends KuiIOSuite {

  private val OutcomeKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Outcome)
  private val KindKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Kind)

  private def longSumPoints(metrics: List[MetricData], name: String) =
    metrics
      .filter(_.getName == name)
      .flatMap(_.getLongSumData.getPoints.asScala.toList)

  test("otel4s records filter compile counter with outcome=success and outcome=failure") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.filter")
        metrics <- FilterMetrics.otel4s[IO](meter)
        _ <- metrics.compiled("success")
        _ <- metrics.compiled("success")
        _ <- metrics.compiled("failure")
        collected <- testkit.collectMetrics
      } yield {
        val counts = longSumPoints(collected, MetricNames.FilterCompile).map { point =>
          point.getAttributes.get(OutcomeKey) -> point.getValue
        }.toMap

        assertEquals(
          counts,
          Map(
            "success" -> 2L,
            "failure" -> 1L
          )
        )
      }
    }
  }

  test("otel4s records filter errors counter with kind=runtime and kind=timeout") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.filter")
        metrics <- FilterMetrics.otel4s[IO](meter)
        _ <- metrics.errored("runtime")
        _ <- metrics.errored("timeout")
        _ <- metrics.errored("timeout")
        collected <- testkit.collectMetrics
      } yield {
        val counts = longSumPoints(collected, MetricNames.FilterErrors).map { point =>
          point.getAttributes.get(KindKey) -> point.getValue
        }.toMap

        assertEquals(
          counts,
          Map(
            "runtime" -> 1L,
            "timeout" -> 2L
          )
        )
      }
    }
  }

  test("noop executes every counter hook cleanly") {
    val noop = FilterMetrics.noop[IO]
    for {
      _ <- noop.compiled("success")
      _ <- noop.compiled("failure")
      _ <- noop.errored("runtime")
      _ <- noop.errored("timeout")
    } yield ()
  }
}
